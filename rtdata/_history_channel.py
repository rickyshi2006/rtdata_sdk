"""Transport and admission state for a history-only connection."""

import json
import threading
import time

from . import _protocol as wire
from ._connection import Connection
from ._history_capability_runtime import HistoryCapabilityRuntime
from ._history_limits import DEFAULT_MAX_ROWS, login_history_max_rows
from .exceptions import AuthenticationError, DiscoveryError, DisconnectedError, QueryTimeoutError


def login_hint(payload):
    if not 1 < len(payload) <= 4096 or payload[0] != 1:
        return {}
    try:
        result = json.loads(payload[1:])
    except (ValueError, RecursionError):
        return {}
    return result if isinstance(result, dict) else {}


def history_endpoint(api_url, primary, scope, token, timeout):
    if not api_url:
        if scope != "same_home":
            raise DiscoveryError("History channel requires service discovery")
        return primary
    from ._discovery import discover_endpoint

    extra = {'history_routing': 'independent_v1'} if scope == 'independent' else {}
    info = discover_endpoint(api_url, token, timeout=timeout, purpose="history", **extra)
    if isinstance(info, dict) and info.get("purpose") == "history":
        host, port = info.get("tcp_host"), info.get("tcp_port")
        protocol = info.get("protocol")
        features = protocol.get("features_enabled") if isinstance(protocol, dict) else None
        if (isinstance(host, str) and host and type(port) is int and 0 < port <= 65535
                and isinstance(features, list) and "client_channels_v1" in features):
            if scope == 'independent' and (info.get('history_channel_scope') != 'independent'
                    or 'history_independent_routing_v1' not in features):
                raise DiscoveryError("Independent history discovery not supported")
            return host, port
    raise DiscoveryError("Service discovery did not return a history channel")


class HistoryChannel:
    def __init__(self, endpoint, parent, heartbeat, template, on_frame, on_disconnect, *, independent=False):
        self.parent = parent
        self.independent = independent
        self.node_id = ''
        self.max_rows = DEFAULT_MAX_ROWS
        self.capability = HistoryCapabilityRuntime(
            advertise=template.advertise, default_enabled=template.default_enabled,
            max_block_bytes=template.max_block_bytes, ack_timeout=template.ack_timeout,
        )
        self._auth_done = threading.Event()
        self._auth_success = False
        self._auth_error = None
        self._closed = False
        self._on_frame = on_frame
        self._on_disconnect = on_disconnect
        self.conn = Connection(
            *endpoint, on_message=self._receive, on_disconnected=self._disconnect,
            heartbeat_interval=heartbeat, auto_reconnect=False,
        )

    @property
    def ready(self):
        return not self._closed and self._auth_success and self.conn.connected

    def authenticate(self, token, deadline):
        if not self.conn.send_for_generation(wire.encode_channel_auth(token, independent=self.independent), self.conn.generation):
            raise DisconnectedError("History connection lost before authentication")
        if not self._auth_done.wait(max(0.0, deadline - time.monotonic())):
            raise QueryTimeoutError("History channel authentication timed out")
        if not self.ready:
            if self._auth_error is not None:
                raise AuthenticationError(self._auth_error)
            raise DisconnectedError("History connection disconnected during authentication")

    def close(self):
        self._closed = True
        self.conn.close(wait=False)
        self.capability.reset("history_channel_closed")
        self._auth_done.set()

    def _disconnect(self, reason):
        # Let authentication consume an explicit rejection even if FIN follows it.
        self.capability.reset("history_channel_disconnected")
        self._auth_done.set()
        self._on_disconnect(self, reason)

    def _receive(self, kind, symbol_id, payload, generation, conn):
        if self._closed or conn is not self.conn or generation != conn.generation:
            return
        if not self._auth_done.is_set():
            if kind != wire.MsgType.AUTH_RESPONSE:
                return
            accepted, message = wire.decode_auth_response(payload)
            hint = login_hint(payload)
            compatible = (not self.independent or (
                hint.get('history_independent_routing_v1') is True
                and hint.get('history_channel_scope') == 'independent'
                and hint.get('history_symbol_identity') == 'code_echo_v1'))
            if accepted and hint.get("connection_purpose") == "history" and compatible:
                self.node_id = hint.get('node_id', '')
                self.max_rows = login_history_max_rows(payload)
                self.capability.begin_offer(lambda offer: conn.send_for_generation(
                    wire.build_message(wire.MsgType.CAPABILITY_OFFER, 0, offer), generation,
                ))
                self._auth_success = True
            else:
                self._auth_error = "History channel authentication rejected"
                if not accepted and message:
                    self._auth_error += ": " + message
            self._auth_done.set()
            return
        if not self.ready:
            return
        if kind == wire.MsgType.CAPABILITY_ACK:
            self.capability.handle_ack(payload)
        elif kind == wire.MsgType.TOKEN_STATUS:
            try:
                status = wire.decode_token_status(payload)
            except ValueError:
                return
            if status.status in {"expired", "disabled", "revoked"}:
                self.close()
                self._on_disconnect(self, "History token " + status.status)
        else:
            self._on_frame(kind, payload, generation, conn)
