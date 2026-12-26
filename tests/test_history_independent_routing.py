import json
import socket
import struct
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from rtdata import DisconnectedError, DiscoveryError, QueryCancelledError
from rtdata import _protocol as wire
from rtdata import _session_capabilities as sessions
from rtdata import _session_handoff_protocol as handoff
from rtdata import _session_rehome_protocol as rehome
from rtdata import _history_capabilities as caps
from rtdata import _history_v2_codec as codec
from rtdata import _history_v2_protocol as v2
from rtdata._history_channel import history_endpoint
from test_history_dedicated_channel import (
    TOKEN, SYMBOL, SID, TS, send, send_history_v2, negotiate_history,
)
import test_history_dedicated_channel as dedicated
from test_realtime_loopback import Peer, read_frame


def hint(purpose):
    return b'\x01' + json.dumps(dict(
        connection_purpose=purpose, history_dedicated_channel_v1=True,
        history_channel_scope='independent', history_independent_routing_v1=True,
        history_symbol_identity='code_echo_v1', node_id=purpose,
        history_max_rows=0,
    )).encode()


def accept(peer, purpose):
    sock, _ = peer.listener.accept()
    peer.sockets.append(sock)
    sock.settimeout(4)
    kind, symbol, body = read_frame(sock)
    assert (kind, symbol) == (wire.MsgType.CHANNEL_AUTH, 0)
    assert struct.unpack('!HBBHH', body[:8]) == (1, int(purpose == 'history'), 1, len(TOKEN), 0)
    send(sock, wire.MsgType.AUTH_RESPONSE, hint(purpose))
    if purpose == 'history':
        negotiate_history(peer, sock)
    return sock


def route(peer, purpose):
    return dict(tcp_host='127.0.0.1', tcp_port=peer.port, node_id=purpose,
                purpose=purpose, symbol_map_version=1, history_channel_scope='independent',
                protocol=dict(features_enabled=['client_channels_v1', 'history_independent_routing_v1']))


class IndependentHistoryTest(unittest.TestCase):
    def setup_client(self, scenario):
        return dedicated.DedicatedHistoryTest.setup_peer(self, scenario, api=True)

    def test_stream_download_pages_share_history_tcp_after_primary_drop(self):
        first_seen = threading.Event()
        primary_gone = threading.Event()
        finished = threading.Event()
        requests = []

        def history_scenario(peer):
            sock = accept(peer, 'history')
            for timestamp in (TS, TS + 1, TS + 2):
                _, _, request = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
                requests.append(request)
                assert struct.unpack_from('!I', request, 25)[0] == 5000
                assert struct.unpack_from('!I', request, 4)[0] == 0
                assert struct.unpack_from('!qq', request, 9) == (timestamp, TS + 3)
                if timestamp == TS:
                    first_seen.set()
                    assert primary_gone.wait(3)
                send_history_v2(sock, request, timestamp=timestamp, symbol_id=0)
            finished.wait(3)

        history = Peer(history_scenario)
        self.addCleanup(history.close)

        def primary_scenario(peer):
            sock = accept(peer, 'primary')
            assert first_seen.wait(3)
            sock.shutdown(socket.SHUT_RDWR)
            sock.close()

        primary, client, api = self.setup_client(primary_scenario)
        client.on_disconnect(lambda _: primary_gone.set())

        def discover(*args, **kwargs):
            return route(history, 'history') if kwargs.get('purpose') == 'history' else route(primary, 'primary')

        try:
            with patch('rtdata._discovery.discover_endpoint', side_effect=discover):
                # The new API opens/authenticates its first connection within the page budget.
                pages = list(api.iter_kline_pages(SYMBOL, '1m', TS, TS + 2, page_timeout=3))
                self.assertEqual([page.rows[0].timestamp for page in pages], [TS, TS + 1, TS + 2])
                self.assertTrue(pages[-1].checkpoint.completed)
                self.assertEqual(pages[-1].checkpoint.rows_returned, 3)
                self.assertFalse(client.is_connected)
                self.assertEqual(len(history.sockets), 1)
                self.assertEqual(len(requests), 3)
                self.assertEqual(primary.errors + history.errors, [])
        finally:
            finished.set()

    def test_stream_cancel_and_resume_leave_other_query_on_same_history_tcp(self):
        request_seen = threading.Event()
        cancelled = threading.Event()
        finished = threading.Event()
        cancels = []
        requests = []

        def history_scenario(peer):
            sock = accept(peer, 'history')
            _, _, first = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
            requests.append(first)
            send_history_v2(sock, first, timestamp=TS, symbol_id=0)
            _, _, second = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
            requests.append(second)
            request_seen.set()
            _, _, body = peer.until(sock, wire.MsgType.HISTORY_CANCEL)
            cancel = v2.HistoryCancel.decode(body)
            assert cancel.request_id == struct.unpack_from('!I', second)[0]
            assert cancel.reason == v2.CancelReason.CLIENT_CANCEL
            cancels.append(cancel)
            cancelled.set()
            # An independent legacy public call remains usable without replacing TCP.
            _, _, other = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
            send_history_v2(sock, other, timestamp=TS + 10, symbol_id=0)
            _, _, resumed = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
            requests.append(resumed)
            assert struct.unpack_from('!q', resumed, 9)[0] == TS + 1
            assert struct.unpack_from('!I', resumed, 25)[0] == 5000
            send_history_v2(sock, resumed, timestamp=TS + 1, symbol_id=0)
            finished.wait(3)

        history = Peer(history_scenario)
        self.addCleanup(history.close)
        primary, client, api = self.setup_client(lambda peer: accept(peer, 'primary'))

        def discover(*args, **kwargs):
            return route(history, 'history') if kwargs.get('purpose') == 'history' else route(primary, 'primary')

        try:
            with patch('rtdata._discovery.discover_endpoint', side_effect=discover), \
                    ThreadPoolExecutor(max_workers=1) as pool:
                api.connect()
                download = api.iter_kline_pages(SYMBOL, '1m', TS, TS + 1, page_timeout=3)
                first = next(download)
                pending = pool.submit(next, download)
                self.assertTrue(request_seen.wait(2))
                download.cancel()
                with self.assertRaises(QueryCancelledError):
                    pending.result(2)
                self.assertTrue(cancelled.wait(2))
                self.assertEqual(download.checkpoint, first.checkpoint)
                self.assertEqual(api.get_kline(SYMBOL, '1m', timeout=2)[0].timestamp, TS + 10)
                resumed = api.iter_kline_pages(SYMBOL, '1m', TS, TS + 1,
                                              page_timeout=3, resume=first.checkpoint)
                page = next(resumed)
                self.assertEqual(page.rows[0].timestamp, TS + 1)
                self.assertTrue(page.checkpoint.completed)
                self.assertEqual(len(history.sockets), 1)
                self.assertEqual(len(cancels), 1)
                self.assertEqual(primary.errors + history.errors, [])
        finally:
            finished.set()

    def test_all_history_wrappers_do_not_require_primary_reconnection(self):
        from rtdata import API
        api = API(TOKEN, api_url='https://discovery.invalid')
        self.addCleanup(api.close)
        api._client._history_channel_scope = 'independent'
        with patch.object(api._client, 'connect', side_effect=AssertionError('primary reconnect')):
            for method, args in [('get_kline', (SYMBOL,)), ('get_kline_range', (SYMBOL,)),
                                 ('get_kline_for_day', (SYMBOL, '2026-01-01')),
                                 ('get_kline_for_today', (SYMBOL,))]:
                with patch.object(api._client, method, return_value=[]) as query:
                    self.assertEqual(getattr(api, method)(*args), [])
                    query.assert_called_once()

    def test_terminal_primary_auth_revokes_existing_independent_history(self):
        from rtdata import API
        api = API(TOKEN, api_url='https://discovery.invalid')
        self.addCleanup(api.close)
        api._client._history_channel_scope = 'independent'
        with patch.object(api._client, '_close_history_channel') as close:
            api._client._handle_auth_response(b'\x00Token has expired')
            close.assert_called_once()

    def test_close_reopen_fences_old_history_discovery(self):
        started = threading.Event()
        release = threading.Event()
        primary, client, api = self.setup_client(lambda peer: accept(peer, 'primary'))
        def delayed_discovery(*args):
            started.set()
            self.assertTrue(release.wait(3))
            return '127.0.0.1', primary.port
        with patch('rtdata._discovery.discover_endpoint', return_value=route(primary, 'primary')):
            api.connect()
        with patch('rtdata.client.history_endpoint', side_effect=delayed_discovery), \
                ThreadPoolExecutor(max_workers=1) as pool:
            old = pool.submit(client._get_history_channel, time.monotonic() + 4)
            self.assertTrue(started.wait(2))
            api.close()
            # Simulate a subsequent connect restoring the same negotiated scope.
            client._closed = False
            client._history_channel_scope = 'independent'
            release.set()
            with self.assertRaisesRegex(DisconnectedError, 'Client changed'):
                old.result(3)
            self.assertIsNone(client._history_channel)

    def test_primary_drop_preserves_pages_and_new_history_calls(self):
        pending = threading.Event()
        primary_gone = threading.Event()
        requests = []

        def history_scenario(peer):
            sock = accept(peer, 'history')
            for page in range(3):
                _, _, request = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
                requests.append(request)
                assert struct.unpack_from('!I', request, 4)[0] == 0
                if page == 0:
                    pending.set()
                    assert primary_gone.wait(3)
                send_history_v2(sock, request, timestamp=TS + page, symbol_id=0)

        history = Peer(history_scenario)
        self.addCleanup(history.close)

        def primary_scenario(peer):
            sock = accept(peer, 'primary')
            assert pending.wait(3)
            sock.shutdown(socket.SHUT_RDWR)
            sock.close()

        primary, client, api = self.setup_client(primary_scenario)
        client.on_disconnect(lambda _: primary_gone.set())
        def discover(*args, **kwargs):
            if kwargs.get('purpose') == 'history':
                self.assertEqual(kwargs.get('history_routing'), 'independent_v1')
                return route(history, 'history')
            return route(primary, 'primary')

        with patch('rtdata._discovery.discover_endpoint', side_effect=discover):
            api.connect()
            rows = api.get_kline(SYMBOL, '1m', start=TS, end=TS + 1, timeout=4)
            self.assertEqual([r.timestamp for r in rows], [TS, TS + 1])
            client._symbol_map.update_from_dict({SID + 1: SYMBOL}, 2)
            rows = api.get_kline(SYMBOL, '1m', timeout=2)
            self.assertEqual(rows[0].timestamp, TS + 2)
            self.assertEqual(api.history_node_id, 'history')
            self.assertFalse(client.is_connected)
            self.assertEqual(len(history.sockets), 1)
        self.assertEqual(primary.errors + history.errors, [])

    def test_concurrent_first_calls_share_one_independent_history_socket(self):
        release = threading.Event()
        def scenario(peer):
            sock = accept(peer, 'history')
            requests = [peer.until(sock, wire.MsgType.HISTORY_REQUEST)[2] for _ in range(2)]
            self.assertNotEqual(requests[0][:4], requests[1][:4])
            for request in reversed(requests):
                self.assertEqual(struct.unpack_from('!I', request, 4)[0], 0)
                send_history_v2(sock, request, symbol_id=0)
            release.wait(3)
        history = Peer(scenario)
        self.addCleanup(history.close)
        primary, client, api = self.setup_client(lambda peer: accept(peer, 'primary'))
        def discover(*args, **kwargs):
            return route(history, 'history') if kwargs.get('purpose') == 'history' else route(primary, 'primary')
        with patch('rtdata._discovery.discover_endpoint', side_effect=discover), \
                ThreadPoolExecutor(max_workers=2) as pool:
            api.connect()
            queries = [pool.submit(api.get_kline, SYMBOL, '1m', timeout=3) for _ in range(2)]
            self.assertEqual([query.result(4)[0].volume for query in queries], [10, 10])
            self.assertEqual(len(history.sockets), 1)
            self.assertTrue(client.is_connected)
        release.set()
        self.assertEqual(primary.errors + history.errors, [])

    def test_history_failure_and_stale_disconnect_leave_primary_and_replacement(self):
        keep_open = threading.Event()
        request_seen = threading.Event()
        release_old = threading.Event()
        def history_scenario(peer):
            old = accept(peer, 'history')
            peer.until(old, wire.MsgType.HISTORY_REQUEST)
            request_seen.set()
            assert release_old.wait(3)
            old.shutdown(socket.SHUT_RDWR)
            old.close()
            new = accept(peer, 'history')
            _, _, request = peer.until(new, wire.MsgType.HISTORY_REQUEST)
            send_history_v2(new, request, symbol_id=0)
            keep_open.wait(3)
        history = Peer(history_scenario)
        self.addCleanup(history.close)
        primary, client, api = self.setup_client(lambda peer: accept(peer, 'primary'))
        def discover(*args, **kwargs):
            return route(history, 'history') if kwargs.get('purpose') == 'history' else route(primary, 'primary')
        with patch('rtdata._discovery.discover_endpoint', side_effect=discover):
            api.connect()
            with ThreadPoolExecutor(max_workers=1) as pool:
                future = pool.submit(api.get_kline, SYMBOL, '1m', timeout=2)
                self.assertTrue(request_seen.wait(2))
                old = client._history_channel
                release_old.set()
                with self.assertRaises(DisconnectedError):
                    future.result(3)
            self.assertTrue(client.is_connected)
            self.assertEqual(api.get_kline(SYMBOL, '1m', timeout=2)[0].volume, 10)
            replacement = client._history_channel
            client._history_channel_disconnected(old, 'late old callback')
            self.assertIs(client._history_channel, replacement)
            api.close()
            self.assertFalse(replacement.ready)
        keep_open.set()
        self.assertEqual(primary.errors + history.errors, [])

    def test_fixed_host_and_discovery_downgrade_fail_closed(self):
        with self.assertRaises(DiscoveryError):
            history_endpoint(None, ('127.0.0.1', 1234), 'independent', TOKEN, 1)
        old = dict(tcp_host='127.0.0.1', tcp_port=1234, purpose='history',
                   protocol=dict(features_enabled=['client_channels_v1']))
        with patch('rtdata._discovery.discover_endpoint', return_value=old):
            with self.assertRaises(DiscoveryError):
                history_endpoint('https://discovery.invalid', ('127.0.0.1', 1), 'independent', TOKEN, 1)

    @unittest.skipUnless(codec.zstd_available(), 'Zstandard not installed')
    def test_primary_auto_rehome_restores_subscription_while_history_streams(self):
        subscribed = threading.Event()
        restored = threading.Event()
        query_seen = threading.Event()
        window_seen = threading.Event()
        release = threading.Event()
        discovery_calls = []

        def negotiate(peer, sock):
            _, _, offer = peer.until(sock, wire.MsgType.SESSION_CAPABILITY_OFFER)
            self.assertTrue(sessions.SessionCapabilities.decode(offer))
            send(sock, wire.MsgType.SESSION_CAPABILITY_ACK,
                 sessions.handoff_capabilities(sessions.Role.CLOUD).encode())

        def destination_scenario(peer):
            sock, _ = peer.listener.accept()
            peer.sockets.append(sock)
            sock.settimeout(4)
            kind, _, ticket = read_frame(sock)
            self.assertEqual(kind, wire.MsgType.SESSION_HANDOFF_OFFER)
            self.assertEqual(handoff.HandoffTicket.decode(ticket).target_node_id, 'destination')
            kind, _, body = read_frame(sock)
            self.assertEqual(kind, wire.MsgType.CHANNEL_AUTH)
            self.assertEqual(struct.unpack('!HBBHH', body[:8]), (1, 0, 1, len(TOKEN), 0))
            send(sock, wire.MsgType.AUTH_RESPONSE, hint('primary'))
            negotiate(peer, sock)
            peer.subscribe(sock)
            restored.set()
            release.wait(4)

        destination = Peer(destination_scenario)
        self.addCleanup(destination.close)

        def history_scenario(peer):
            sock = accept(peer, 'history')
            _, _, request = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
            rid = struct.unpack_from('!I', request)[0]
            self.assertEqual(struct.unpack_from('!I', request, 4)[0], 0)
            options = v2.RequestOptions.decode(request[-v2.REQUEST_OPTIONS_STRUCT.size:])
            block = codec.encode_columnar_block([(TS, 1, 2, 1, 2, 10)], options.max_block_bytes)
            begin = v2.HistoryBegin(rid, 0, 1, 1, TS, TS, max_block_bytes=options.max_block_bytes)
            send(sock, wire.MsgType.HISTORY_BEGIN, begin.encode())
            query_seen.set()
            self.assertTrue(restored.wait(4))
            data = v2.HistoryDataHeader(rid, 0, 1, len(block.uncompressed), len(block.compressed), TS, TS)
            send(sock, wire.MsgType.HISTORY_DATA, data.encode(options.max_block_bytes) + block.compressed)
            _, _, window = peer.until(sock, wire.MsgType.HISTORY_WINDOW_UPDATE)
            self.assertEqual(v2.HistoryWindowUpdate.decode(window).request_id, rid)
            window_seen.set()
            send(sock, wire.MsgType.HISTORY_END,
                 v2.HistoryEnd(rid, 1, len(block.uncompressed), len(block.compressed), 1, 0).encode())
            release.wait(4)

        history = Peer(history_scenario)
        self.addCleanup(history.close)

        def source_scenario(peer):
            sock = accept(peer, 'primary')
            negotiate(peer, sock)
            peer.subscribe(sock)
            subscribed.set()
            self.assertTrue(query_seen.wait(4))
            ticket = handoff.make_ticket(TOKEN, 'source', 'destination', 42, 'synthetic-key')
            request = rehome.RehomeRequest(42, 'destination', flags=rehome.FLAG_HANDOFF_TICKET,
                                          handoff_ticket=ticket)
            send(sock, wire.MsgType.SESSION_REHOME, request.encode())
            release.wait(4)

        primary, client, api = self.setup_client(source_scenario)
        client._history_capability.advertise = True
        client._history_capability.default_enabled = True

        def discover(*args, **kwargs):
            discovery_calls.append(kwargs)
            if kwargs.get('purpose') == 'history':
                return route(history, 'history')
            target = kwargs.get('target_node_id')
            info = route(destination if target else primary, 'primary')
            info['node_id'] = target or 'source'
            info['protocol']['features_enabled'] += ['session_rehome_v1', 'session_rehome_handoff_v1']
            info['protocol']['features_supported'] = list(info['protocol']['features_enabled'])
            return info

        with patch('rtdata._discovery.discover_endpoint', side_effect=discover), \
                patch('rtdata._connection.random.uniform', return_value=0):
            api.connect()
            generation = client._conn.generation
            api.subscribe([SYMBOL])
            self.assertTrue(subscribed.wait(3))
            rows = api.get_kline(SYMBOL, '1m', timeout=6)
            self.assertEqual([(row.timestamp, row.volume) for row in rows], [(TS, 10)])
            self.assertTrue(restored.is_set() and window_seen.is_set())
            self.assertGreater(client._conn.generation, generation)
            self.assertEqual(client.current_node_id, 'destination')
            self.assertEqual(api.history_node_id, 'history')
            self.assertEqual(len(history.sockets), 1)
            target_calls = [call for call in discovery_calls if call.get('target_node_id')]
            self.assertEqual(target_calls[0]['history_routing'], 'independent_v1')
        release.set()
        self.assertEqual(primary.errors + history.errors + destination.errors, [])

    def test_wrong_symbol_identity_fails_query_without_losing_primary(self):
        release = threading.Event()
        def scenario(peer):
            sock = accept(peer, 'history')
            _, _, request = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
            send_history_v2(sock, request, symbol_id=SID)
            release.wait(3)
        history = Peer(scenario)
        self.addCleanup(history.close)
        primary, client, api = self.setup_client(lambda peer: accept(peer, 'primary'))
        def discover(*args, **kwargs):
            return route(history, 'history') if kwargs.get('purpose') == 'history' else route(primary, 'primary')
        with patch('rtdata._discovery.discover_endpoint', side_effect=discover):
            api.connect()
            from rtdata import QueryError
            with self.assertRaisesRegex(QueryError, 'symbol_id mismatch'):
                api.get_kline(SYMBOL, '1m', timeout=2)
            self.assertTrue(client.is_connected)
        release.set()
        self.assertEqual(primary.errors + history.errors, [])


if __name__ == '__main__':
    unittest.main()
