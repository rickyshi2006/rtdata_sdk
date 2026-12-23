import json
import socket
import struct
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from unittest.mock import patch

from rtdata import API, AuthenticationError, DisconnectedError, DiscoveryError, QueryError, QueryTimeoutError, RtdataClient
from rtdata import _history_capabilities as cap
from rtdata import _history_v2_codec as codec
from rtdata import _history_v2_protocol as v2
from rtdata import _protocol as wire
from rtdata import _realtime_capability as realtime_cap
from rtdata import _realtime_protocol as realtime_wire
from rtdata._market_subscription import IDENTITIES, IDENTITY_ACK, REQUEST, RESPONSE
from test_realtime_client import fixture
from test_realtime_loopback import Peer, read_frame


TOKEN = 'test-token'
SYMBOL = 'TEST.US'
TS = 1793318400000
SID = 9001
PRIMARY = b'\x01{"connection_purpose":"primary","history_dedicated_channel_v1":true,"history_channel_scope":"same_home"}'
HISTORY = b'\x01{"connection_purpose":"history","history_max_rows":37}'


def send(sock, kind, payload, symbol_id=0):
    sock.sendall(wire.build_message(kind, symbol_id, payload))


def accept_history(peer, reply=HISTORY, *, v2_enabled=True):
    sock, _ = peer.listener.accept()
    peer.sockets.append(sock)
    sock.settimeout(4)
    kind, symbol, body = read_frame(sock)
    assert (kind, symbol) == (wire.MsgType.CHANNEL_AUTH, 0)
    assert struct.unpack('!HBBHH', body[:8]) == (1, 1, 0, len(TOKEN), 0)
    assert body[8:] == TOKEN.encode()
    if reply is not None:
        send(sock, wire.MsgType.AUTH_RESPONSE, reply)
        if reply[:1] == b'\x01':
            negotiate_history(peer, sock, v2_enabled=v2_enabled)
    return sock


def negotiate_history(peer, sock, *, v2_enabled=True):
    _, _, offer = peer.until(sock, wire.MsgType.CAPABILITY_OFFER)
    assert cap.v2_eligible(cap.HistoryCapabilities.decode(offer))
    factory = cap.v2_capabilities if v2_enabled else cap.v1_capabilities
    send(sock, wire.MsgType.CAPABILITY_ACK, factory(cap.CapabilityRole.CLOUD).encode())


def send_history_v2(sock, request, volume=10, *, timestamp=TS, symbol_id=SID):
    reqid = struct.unpack_from('!I', request)[0]
    options = v2.RequestOptions.decode(request[-v2.REQUEST_OPTIONS_STRUCT.size:])
    block = codec.encode_columnar_block([(timestamp, 1, 2, 1, 2, volume, 30, 0)], options.max_block_bytes)
    begin = v2.HistoryBegin(reqid, symbol_id, 1, 1, timestamp, timestamp,
                           max_block_bytes=options.max_block_bytes)
    data = v2.HistoryDataHeader(reqid, 0, 1, len(block.uncompressed), len(block.compressed), timestamp, timestamp)
    end = v2.HistoryEnd(reqid, 1, len(block.uncompressed), len(block.compressed), 1, 0)
    send(sock, wire.MsgType.HISTORY_BEGIN, begin.encode())
    send(sock, wire.MsgType.HISTORY_DATA, data.encode(options.max_block_bytes) + block.compressed)
    send(sock, wire.MsgType.HISTORY_END, end.encode())


def history_v1(request, volume=10):
    reqid = struct.unpack_from('!I', request)[0]
    body = struct.pack('!IIBIHHH', reqid, SID, 1, 1, 0, 1, 1)
    row = struct.pack('!q', TS) + struct.pack('<ffff', 1, 2, 1, 2)
    return body + row + struct.pack('!Q', volume) + struct.pack('<d', 30) + struct.pack('!Q', 0)


def assert_history_request(request):
    assert struct.unpack_from('!I', request, 25)[0] == 37
    code_len = struct.unpack_from('!H', request, 29)[0]
    assert request[31 + code_len] & 0x80
    v2.RequestOptions.decode(request[-v2.REQUEST_OPTIONS_STRUCT.size:])


class DedicatedHistoryTest(unittest.TestCase):
    def setup_peer(self, scenario, *, api=False, v2_enabled=True, timeout=1, realtime='legacy'):
        peer = Peer(scenario)
        self.addCleanup(peer.close)
        cache = tempfile.TemporaryDirectory()
        self.addCleanup(cache.cleanup)
        kwargs = dict(symbol_cache_dir=cache.name, history_cache_enabled=False,
                      history_v2_advertise=v2_enabled, realtime_protocol=realtime,
                      history_capability_ack_timeout=timeout, async_callbacks=False)
        if api:
            public = API(TOKEN, api_url='https://discovery.invalid', **kwargs)
            client = public._client
        else:
            public = client = RtdataClient(TOKEN, port=peer.port, auto_reconnect=False, **kwargs)
        self.addCleanup(public.close)
        client._symbol_map.update_from_dict({SID: SYMBOL}, 1)
        return peer, client, public

    def test_concurrent_first_calls_share_history_socket_and_realtime_continues(self):
        tick = threading.Event()
        subscribed = threading.Event()

        def scenario(peer):
            primary = peer.accept(PRIMARY)
            peer.subscribe(primary)
            subscribed.set()
            history = accept_history(peer)
            _, _, first = peer.until(history, wire.MsgType.HISTORY_REQUEST)
            _, _, second = peer.until(history, wire.MsgType.HISTORY_REQUEST)
            for request in (first, second):
                assert_history_request(request)
            send(primary, wire.MsgType.HISTORY_RESPONSE, history_v1(first, 999))
            quote = struct.pack('>I', 1) + struct.pack('<fff', 1, 2, 2) + struct.pack('!Qq', 10, TS)
            send(primary, wire.MsgType.SNAPSHOT_FULL, quote, SID)
            assert tick.wait(3), 'realtime stalled before history response'
            send_history_v2(history, second, 20)
            send_history_v2(history, first, 10)
            _, _, third = peer.until(history, wire.MsgType.HISTORY_REQUEST)
            send_history_v2(history, third, 30)

        peer, client, _ = self.setup_peer(scenario)

        @client.on_quote
        def on_quote(quote):
            if quote.symbol == SYMBOL:
                tick.set()

        client.connect(timeout=2)
        client.subscribe([SYMBOL])
        self.assertTrue(subscribed.wait(2))
        original = client._conn._sock
        self.assertIsNone(client._history_channel)
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [pool.submit(client.get_kline, SYMBOL, '1m', timeout=3) for _ in range(2)]
            self.assertEqual(sorted(f.result(4)[0].volume for f in futures), [10, 20])
        self.assertEqual(client.get_kline(SYMBOL, '1m', timeout=2)[0].volume, 30)
        self.assertIs(client._conn._sock, original)
        self.assertEqual(len(peer.sockets), 2)
        self.assertEqual(peer.errors, [])

    @unittest.skipUnless(codec.zstd_available(), 'Zstandard not installed')
    def test_market_subscription_continues_with_compressed_history_on_separate_endpoint(self):
        market_code, market_sid = 'EUR.USD', 12
        history_pending = threading.Event()
        received_quote = threading.Event()
        saw_window = threading.Event()
        seen = []

        def market_control(sock, kind, **fields):
            send(sock, kind, json.dumps(dict(version=1, **fields)).encode())

        def history_scenario(peer):
            sock = accept_history(peer)
            _, _, request = peer.until(sock, wire.MsgType.HISTORY_REQUEST)
            assert_history_request(request)
            history_pending.set()
            assert received_quote.wait(3), 'market callback stalled during history query'
            reqid, = struct.unpack_from('!I', request)
            options = v2.RequestOptions.decode(request[-v2.REQUEST_OPTIONS_STRUCT.size:])
            block = codec.encode_columnar_block([(TS, 1, 2, 1, 2, 10)], options.max_block_bytes)
            begin = v2.HistoryBegin(reqid, SID, 1, 1, TS, TS, max_block_bytes=options.max_block_bytes)
            data = v2.HistoryDataHeader(reqid, 0, 1, len(block.uncompressed), len(block.compressed), TS, TS)
            end = v2.HistoryEnd(reqid, 1, len(block.uncompressed), len(block.compressed), 1, 0)
            send(sock, wire.MsgType.HISTORY_BEGIN, begin.encode())
            send(sock, wire.MsgType.HISTORY_DATA, data.encode(options.max_block_bytes) + block.compressed)
            _, _, grant = peer.until(sock, wire.MsgType.HISTORY_WINDOW_UPDATE)
            assert v2.HistoryWindowUpdate.decode(grant).request_id == reqid
            assert not any(kind in (REQUEST, IDENTITY_ACK) for kind, _, _ in peer.pending[sock])
            saw_window.set()
            send(sock, wire.MsgType.HISTORY_END, end.encode())

        history = Peer(history_scenario)
        self.addCleanup(history.close)

        def primary_scenario(peer):
            primary = peer.accept(PRIMARY[:-1] + b',"market_subscription_v1":true}')
            hello = json.loads(peer.until(primary, REQUEST)[2])
            assert hello['op'] == 'hello'
            market_control(primary, RESPONSE, request_id=hello['request_id'],
                           state='negotiated', generation=0)
            peer.negotiate(primary)

            def apply(action, generation, admitted_count):
                request = json.loads(peer.until(primary, REQUEST)[2])
                assert request['op'] == ('subscribe' if action == 'add' else 'unsubscribe')
                assert request['markets'] == ['fx']
                rid = request['request_id']
                revision = 'r1'
                market_control(primary, IDENTITIES, request_id=rid, generation=generation,
                               catalog_revision=revision, offset=0, next_offset=1, total=1,
                               done=True, entries=[dict(action=action, symbol_id=market_sid,
                                                        code=market_code, category='fx')])
                ack = json.loads(peer.until(primary, IDENTITY_ACK)[2])
                assert ack == dict(version=1, generation=generation, catalog_revision=revision,
                                   next_offset=1)
                market_control(primary, RESPONSE, request_id=rid, generation=generation,
                               state='applied', admitted_count=admitted_count)

            apply('add', 1, 1)
            assert history_pending.wait(4), 'missing history request'
            quote = fixture(5, code=market_code)
            send(primary, realtime_cap.SNAPSHOT, realtime_wire.encode(quote), market_sid)
            apply('remove', 2, 0)
            seen.extend(kind for kind, _, _ in peer.pending[primary])

        primary, client, api = self.setup_peer(primary_scenario, api=True, v2_enabled=True,
                                               realtime='auto')

        @api.on_quote
        def on_quote(quote):
            if quote.symbol == market_code and quote.wire_version == 2:
                received_quote.set()

        discovery = {
            'tcp_host': '127.0.0.1', 'tcp_port': primary.port, 'symbol_map_version': 1,
            'node_id': 'primary', 'protocol': {'features_supported': ['history_capability_v1']},
        }
        route = {
            'tcp_host': '127.0.0.1', 'tcp_port': history.port, 'node_id': 'history',
            'purpose': 'history', 'protocol': {'features_enabled': ['client_channels_v1']},
        }
        with patch('rtdata._discovery.discover_endpoint', side_effect=[discovery, route]) as discover:
            api.connect()
            discover.assert_called_once()
            original = client._conn._sock
            self.assertEqual(api.subscribe_market('fx').wait_applied(4)['admitted_count'], 1)
            discover.assert_called_once()
            rows = api.get_kline(SYMBOL, '1m', start=TS, end=TS, timeout=5)
            self.assertEqual(api.unsubscribe_market('fx').wait_applied(4)['admitted_count'], 0)
        primary.thread.join(2)
        self.assertFalse(primary.thread.is_alive())
        self.assertIs(client._conn._sock, original)
        self.assertEqual([(r.timestamp, r.volume) for r in rows], [(TS, 10)])
        self.assertTrue(api.history_v2_eligible)
        self.assertTrue(saw_window.is_set())
        self.assertEqual(discover.call_args.kwargs['purpose'], 'history')
        self.assertNotIn('target_node_id', discover.call_args.kwargs)
        for kind in (wire.MsgType.CHANNEL_AUTH, wire.MsgType.HISTORY_REQUEST, wire.MsgType.CAPABILITY_OFFER,
                     wire.MsgType.HISTORY_WINDOW_UPDATE):
            self.assertNotIn(kind, seen)
        self.assertEqual(primary.errors + history.errors, [])

    def test_history_drop_raises_only_on_history_and_next_call_reopens(self):
        def scenario(peer):
            primary = peer.accept(PRIMARY)
            history = accept_history(peer)
            peer.until(history, wire.MsgType.HISTORY_REQUEST)
            history.shutdown(socket.SHUT_RDWR)
            history.close()
            replacement = accept_history(peer)
            _, _, request = peer.until(replacement, wire.MsgType.HISTORY_REQUEST)
            send_history_v2(replacement, request)
            assert primary.fileno() != -1

        peer, client, _ = self.setup_peer(scenario)
        disconnected = []
        client.on_disconnect(disconnected.append)
        client.connect(timeout=2)
        original = client._conn._sock
        with self.assertRaises(DisconnectedError):
            client.get_kline(SYMBOL, '1m', timeout=2)
        self.assertEqual(client.get_kline(SYMBOL, '1m', timeout=2)[0].volume, 10)
        self.assertIs(client._conn._sock, original)
        self.assertEqual(disconnected, [])
        self.assertEqual(peer.errors, [])

    @unittest.skipUnless(codec.zstd_available(), 'Zstandard not installed')
    def test_v2_timeout_cancels_only_on_history_socket(self):
        saw_cancel = threading.Event()

        def scenario(peer):
            primary = peer.accept(PRIMARY)
            history = accept_history(peer)
            _, _, request = peer.until(history, wire.MsgType.HISTORY_REQUEST)
            reqid, = struct.unpack_from('!I', request)
            options = v2.RequestOptions.decode(request[-v2.REQUEST_OPTIONS_STRUCT.size:])
            assert options.max_block_bytes > 0
            _, _, cancel = peer.until(history, wire.MsgType.HISTORY_CANCEL)
            assert v2.HistoryCancel.decode(cancel) == v2.HistoryCancel(reqid, v2.CancelReason.TIMEOUT)
            saw_cancel.set()
            peer.subscribe(primary)
            assert not any(kind == wire.MsgType.HISTORY_CANCEL
                           for kind, _, _ in peer.pending[primary])

        peer, client, _ = self.setup_peer(scenario, v2_enabled=True)
        client.connect(timeout=2)
        original = client._conn._sock
        with self.assertRaises(QueryTimeoutError):
            client.get_kline(SYMBOL, '1m', timeout=0.6)
        self.assertTrue(saw_cancel.wait(2))
        client.subscribe([SYMBOL])
        peer.thread.join(2)
        self.assertFalse(peer.thread.is_alive())
        self.assertEqual(peer.errors, [])
        self.assertIs(client._conn._sock, original)

    def test_bad_history_auth_does_not_fall_back_to_primary(self):
        def scenario(peer):
            peer.accept(PRIMARY)
            sock = accept_history(peer, reply=b'\x00history busy')
            sock.shutdown(socket.SHUT_RDWR)
            sock.close()

        peer, client, _ = self.setup_peer(scenario)
        client.connect(timeout=2)
        with self.assertRaisesRegex(AuthenticationError, 'history busy'):
            client.get_kline(SYMBOL, '1m', timeout=2)
        self.assertTrue(client.is_connected)
        self.assertIsNone(client._history_channel)
        self.assertEqual(peer.errors, [])

    def test_v1_history_ack_sends_no_query_and_primary_remains_usable(self):
        verified = threading.Event()

        def scenario(peer):
            primary = peer.accept(PRIMARY)
            history = accept_history(peer, v2_enabled=False)
            peer.subscribe(primary)
            history.settimeout(0.15)
            with self.assertRaises(socket.timeout):
                read_frame(history)
            self.assertFalse(any(kind == wire.MsgType.HISTORY_REQUEST
                                 for kind, _, _ in peer.pending[primary]))
            verified.set()
            peer.stop.wait(2)

        peer, client, _ = self.setup_peer(scenario)
        client.connect(timeout=2)
        original = client._conn._sock
        with self.assertRaisesRegex(QueryError, 'V1 fallback is disabled'):
            client.get_kline(SYMBOL, '1m', timeout=2)
        self.assertTrue(client.is_connected)
        self.assertIs(client._conn._sock, original)
        self.assertEqual(client._pending_queries, {})
        self.assertIsNone(client._history_v2_worker)
        client.subscribe([SYMBOL])
        self.assertTrue(verified.wait(2))
        self.assertEqual(peer.errors, [])

    def test_history_discovery_failure_does_not_fall_back_to_primary(self):
        peer, client, api = self.setup_peer(lambda p: p.accept(PRIMARY), api=True)
        route = {'tcp_host': '127.0.0.1', 'tcp_port': peer.port, 'symbol_map_version': 1}
        with patch('rtdata._discovery.discover_endpoint',
                   side_effect=[route, DiscoveryError('history unavailable')]):
            api.connect()
            with self.assertRaisesRegex(DiscoveryError, 'unavailable'):
                api.get_kline(SYMBOL, '1m', timeout=2)
        self.assertTrue(client.is_connected)
        self.assertIsNone(client._history_channel)
        self.assertEqual(len(peer.sockets), 1)

    def test_history_auth_timeout_closes_only_history(self):
        def scenario(peer):
            peer.accept(PRIMARY)
            sock = accept_history(peer, reply=None)
            assert sock.recv(1) == b''

        peer, client, _ = self.setup_peer(scenario)
        client.connect(timeout=2)
        with self.assertRaisesRegex(QueryTimeoutError, 'authentication timed out'):
            client.get_kline(SYMBOL, '1m', timeout=0.3)
        peer.thread.join(2)
        self.assertEqual(peer.errors, [])
        self.assertFalse(peer.thread.is_alive())
        self.assertTrue(client.is_connected)

    def test_primary_close_releases_history_and_unblocks_query(self):
        requested = threading.Event()

        def scenario(peer):
            primary = peer.accept(PRIMARY)
            history = accept_history(peer)
            peer.until(history, wire.MsgType.HISTORY_REQUEST)
            requested.set()
            primary.shutdown(socket.SHUT_RDWR)
            primary.close()
            assert history.recv(1) == b''

        peer, client, _ = self.setup_peer(scenario)
        client.connect(timeout=2)
        with self.assertRaises(DisconnectedError):
            client.get_kline(SYMBOL, '1m', timeout=2)
        peer.thread.join(2)
        self.assertTrue(requested.is_set())
        self.assertEqual(peer.errors, [])
        self.assertFalse(peer.thread.is_alive())
        self.assertIsNone(client._history_channel)


if __name__ == '__main__':
    unittest.main()
