import queue
import struct
import threading
import time
import unittest
from unittest import mock

from rtdata import _history_capabilities as capabilities
from rtdata import _history_capability_runtime as capability_runtime
from rtdata import _history_v2_codec as codec
from rtdata import _history_v2_protocol as protocol
from rtdata import _protocol as wire
from rtdata.client import (
    HISTORY_DEFAULT_PAGE_ROWS,
    RtdataClient,
    _HistoryV2DecodeQueue,
)
from rtdata.exceptions import QueryError, QueryTimeoutError
from rtdata._history_v2_stream import HistoryV2RequestState


class FakeConnection:
    def __init__(self, client, rows, raw, *, respond=True):
        self.client = client
        self.rows = rows
        self.raw = raw
        self.respond = respond
        self.connected = True
        self.generation = 1
        self.sent = []
        self._lock = threading.Lock()

    def send(self, message):
        payload_length, _, msg_type = wire.decode_header(message)
        payload = message[wire.HEADER_SIZE :]
        assert payload_length == len(payload)
        with self._lock:
            self.sent.append((msg_type, payload))
        if msg_type == wire.MsgType.HISTORY_REQUEST and self.respond:
            self._respond_to_history(payload)
        return self.connected

    def send_for_generation(self, message, generation):
        return self.generation == generation and self.send(message)

    def _respond_to_history(self, request_payload):
        request_id = struct.unpack_from("!I", request_payload)[0]
        options = protocol.RequestOptions.decode(
            request_payload[-protocol.REQUEST_OPTIONS_STRUCT.size :]
        )
        begin = protocol.HistoryBegin(
            request_id=request_id,
            symbol_id=9001,
            period=1,
            estimated_rows=len(self.rows),
            start_time_ms=self.rows[0][0],
            end_time_ms=self.rows[-1][0],
            max_block_bytes=options.max_block_bytes,
        )
        compressed = b"zstd-frame"
        data_header = protocol.HistoryDataHeader(
            request_id=request_id,
            chunk_seq=0,
            row_count=len(self.rows),
            uncompressed_size=len(self.raw),
            compressed_size=len(compressed),
            first_timestamp_ms=self.rows[0][0],
            last_timestamp_ms=self.rows[-1][0],
        )
        finish = protocol.HistoryEnd(
            request_id=request_id,
            actual_total_rows=len(self.rows),
            actual_uncompressed_bytes=len(self.raw),
            actual_compressed_bytes=len(compressed),
            chunk_count=1,
            last_chunk_seq=0,
        )
        for msg_type, payload in (
            (wire.MsgType.HISTORY_BEGIN, begin.encode()),
            (
                wire.MsgType.HISTORY_DATA,
                data_header.encode(options.max_block_bytes) + compressed,
            ),
            (wire.MsgType.HISTORY_END, finish.encode()),
        ):
            self.client._dispatch_message(
                msg_type,
                0,
                payload,
                self.generation,
                self,
            )

    def close(self):
        self.connected = False

    def sent_frames(self, msg_type):
        with self._lock:
            return [payload for current, payload in self.sent if current == msg_type]


class HistoryV2ClientFlowTest(unittest.TestCase):
    def setUp(self):
        self.rows = [
            (1700000000000, 1.25, 1.50, 1.00, 1.40, 100),
            (1700000060000, 1.40, 1.60, 1.30, 1.55, 200),
            (1700000120000, 1.55, 1.70, 1.50, 1.65, 300),
        ]
        self.raw = codec.encode_columnar_block(self.rows).uncompressed

    def make_client(self, *, default_enabled=True, respond=True):
        with mock.patch.object(capability_runtime.codec, "_zstd", object()):
            client = RtdataClient(
                token="test",
                async_callbacks=False,
                history_cache_enabled=False,
                history_v2_advertise=True,
                history_v2_default=default_enabled,
                history_v2_max_block_bytes=256 * 1024,
            )
        self.assertTrue(client._history_capability.begin_offer(lambda _: True))
        acknowledgement = capabilities.v2_capabilities(
            capabilities.CapabilityRole.CLOUD,
            max_block_bytes=256 * 1024,
        )
        self.assertTrue(
            client._history_capability.handle_ack(acknowledgement.encode())
        )
        connection = FakeConnection(
            client, self.rows, self.raw, respond=respond
        )
        client._conn = connection
        client._authenticated = True
        return client, connection

    def test_v2_request_decodes_off_thread_and_replenishes_window(self):
        client, connection = self.make_client()
        client._history_max_rows = 0
        with mock.patch.object(
            client._symbol_map, "code_to_id", return_value=9001
        ), mock.patch.object(
            codec, "decompress_zstd", return_value=self.raw
        ):
            result = client._perform_history_query(
                "TEST.US",
                "1m",
                1700000000000,
                1700000120000,
                5000,
                2.0,
            )

        self.assertEqual([row.timestamp for row in result], [row[0] for row in self.rows])
        requests = connection.sent_frames(wire.MsgType.HISTORY_REQUEST)
        self.assertEqual(len(requests), 1)
        self.assertEqual(struct.unpack_from("!I", requests[0], 25)[0], HISTORY_DEFAULT_PAGE_ROWS)
        options = protocol.RequestOptions.decode(
            requests[0][-protocol.REQUEST_OPTIONS_STRUCT.size :]
        )
        self.assertEqual(options.max_block_bytes, 256 * 1024)

        updates = connection.sent_frames(wire.MsgType.HISTORY_WINDOW_UPDATE)
        self.assertEqual(len(updates), 1)
        update = protocol.HistoryWindowUpdate.decode(updates[0])
        self.assertEqual(update.received_through_seq, 0)
        self.assertGreater(update.grant_bytes, protocol.OUTER_HEADER_SIZE)
        self.assertFalse(connection.sent_frames(wire.MsgType.HISTORY_CANCEL))
        client.close()

    def test_first_query_waits_for_pending_ack_instead_of_racing_to_v1(self):
        client, connection = self.make_client()
        self.addCleanup(client.close)
        client._history_capability.begin_offer(lambda _: True)
        ack = capabilities.v2_capabilities(capabilities.CapabilityRole.CLOUD).encode()
        timer = threading.Timer(0.05, client._history_capability.handle_ack, args=(ack,))
        timer.start()
        try:
            with mock.patch.object(client._symbol_map, "code_to_id", return_value=9001), \
                    mock.patch.object(codec, "decompress_zstd", return_value=self.raw):
                rows = client._perform_history_query("TEST.US", "1m", 0, 0, 5000, 1)
            self.assertEqual(len(rows), 3)
            request = connection.sent_frames(wire.MsgType.HISTORY_REQUEST)[0]
            protocol.RequestOptions.decode(request[-protocol.REQUEST_OPTIONS_STRUCT.size:])
        finally:
            timer.join()

    def test_negotiation_wait_uses_query_budget_and_sends_no_expired_request(self):
        client, connection = self.make_client()
        self.addCleanup(client.close)
        client._history_capability.begin_offer(lambda _: True)
        start = time.monotonic()
        with self.assertRaises(QueryTimeoutError):
            client._perform_history_query("TEST.US", "1m", 0, 0, 5000, 0.03)
        self.assertLess(time.monotonic() - start, 0.5)
        self.assertEqual(connection.sent_frames(wire.MsgType.HISTORY_REQUEST), [])

    def test_disconnect_wakes_pending_negotiation_without_sending(self):
        client, connection = self.make_client()
        self.addCleanup(client.close)
        client._history_capability.begin_offer(lambda _: True)
        timer = threading.Timer(0.03, client.close)
        timer.start()
        try:
            with self.assertRaisesRegex(Exception, "Connection changed"):
                client._perform_history_query("TEST.US", "1m", 0, 0, 5000, 1)
            self.assertEqual(connection.sent_frames(wire.MsgType.HISTORY_REQUEST), [])
        finally:
            timer.join()

    def test_public_range_encodes_same_half_open_bounds_in_v2(self):
        client, connection = self.make_client(respond=False)
        bounds = []

        def send(message):
            _, _, msg_type = wire.decode_header(message)
            if msg_type != wire.MsgType.HISTORY_REQUEST:
                return True
            payload = message[wire.HEADER_SIZE:]
            request_id = struct.unpack_from('!I', payload)[0]
            start, end = struct.unpack_from('!qq', payload, 9)
            bounds.append((start, end))
            options = protocol.RequestOptions.decode(payload[-protocol.REQUEST_OPTIONS_STRUCT.size:])
            begin = protocol.HistoryBegin(request_id=request_id, symbol_id=9001, period=1,
                                          estimated_rows=0, start_time_ms=start, end_time_ms=end,
                                          max_block_bytes=options.max_block_bytes)
            finish = protocol.HistoryEnd(request_id=request_id, actual_total_rows=0,
                                         actual_uncompressed_bytes=0, actual_compressed_bytes=0,
                                         chunk_count=0, last_chunk_seq=0xFFFFFFFF)
            for kind, body in [(wire.MsgType.HISTORY_BEGIN, begin.encode()),
                               (wire.MsgType.HISTORY_END, finish.encode())]:
                client._dispatch_message(kind, 0, body, 1, connection)
            return True

        connection.send = send
        try:
            with mock.patch.object(client._symbol_map, 'code_to_id', return_value=9001):
                self.assertEqual(client.get_kline('AAPL', '1m',
                                                 start='2025-07-01 09:30', end='2025-07-01 16:00'), [])
            self.assertEqual(bounds, [(1751376600000, 1751400000001)])
        finally:
            client.close()

    def test_timeout_sends_one_idempotent_cancel(self):
        client, connection = self.make_client(respond=False)
        with mock.patch.object(
            client._symbol_map, "code_to_id", return_value=9001
        ):
            with self.assertRaises(QueryTimeoutError):
                client._perform_history_query(
                    "TEST.US", "1m", 0, 0, 5000, 0.05
                )
        cancels = connection.sent_frames(wire.MsgType.HISTORY_CANCEL)
        self.assertEqual(len(cancels), 1)
        cancel = protocol.HistoryCancel.decode(cancels[0])
        self.assertEqual(cancel.reason, protocol.CancelReason.TIMEOUT)
        client.close()

    def test_get_kline_second_page_timeout_cancels_only_current_request(self):
        client, connection = self.make_client(respond=False)
        self.addCleanup(client.close)
        client._history_max_rows = 0
        original_send = connection.send
        requests = []

        def send(message):
            kind = wire.decode_header(message)[2]
            if kind != wire.MsgType.HISTORY_REQUEST:
                return original_send(message)
            payload = message[wire.HEADER_SIZE:]
            request_id = struct.unpack_from('!I', payload)[0]
            requests.append(request_id)
            if len(requests) == 1:
                options = protocol.RequestOptions.decode(payload[-protocol.REQUEST_OPTIONS_STRUCT.size:])
                begin = protocol.HistoryBegin(request_id=request_id, symbol_id=9001, period=1,
                    estimated_rows=1, start_time_ms=100, end_time_ms=100,
                    max_block_bytes=options.max_block_bytes)
                block = codec.encode_columnar_block([(100, 1., 2., .5, 1.5, 10)], options.max_block_bytes)
                data = protocol.HistoryDataHeader(request_id, 0, 1, len(block.uncompressed),
                                                   len(block.compressed), 100, 100)
                end = protocol.HistoryEnd(request_id, 1, len(block.uncompressed), len(block.compressed), 1, 0)
                for kind, body in ((wire.MsgType.HISTORY_BEGIN, begin.encode()),
                                  (wire.MsgType.HISTORY_DATA, data.encode(options.max_block_bytes) + block.compressed),
                                  (wire.MsgType.HISTORY_END, end.encode())):
                    client._dispatch_message(kind, 0, body, connection.generation, connection)
            return True

        connection.send = send
        with mock.patch.object(client._symbol_map, 'code_to_id', return_value=9001):
            with self.assertRaises(QueryTimeoutError):
                client.get_kline('TEST.US', '1m', start=100, end=101, timeout=0.3)
        self.assertEqual(len(requests), 2)
        cancels = connection.sent_frames(wire.MsgType.HISTORY_CANCEL)
        self.assertEqual(len(cancels), 1)
        cancel = protocol.HistoryCancel.decode(cancels[0])
        self.assertEqual(cancel.request_id, requests[1])
        self.assertEqual(cancel.reason, protocol.CancelReason.TIMEOUT)
        self.assertEqual(client._pending_queries, {})
        self.assertTrue(connection.connected)

    def test_requested_row_limit_is_checked_before_decompressing_oversized_block(self):
        state = HistoryV2RequestState(request_id=1, options=protocol.RequestOptions(),
                                      capability_generation=1, max_rows=5000)
        options = state.options
        begin = protocol.HistoryBegin(request_id=1, symbol_id=9001, period=1,
            estimated_rows=5001, start_time_ms=100, end_time_ms=6000,
            max_block_bytes=options.max_block_bytes)
        state.handle_frame(wire.MsgType.HISTORY_BEGIN, begin.encode())
        data = protocol.HistoryDataHeader(1, 0, 5001, 100, 1, 100, 6000)
        with mock.patch.object(codec, 'decompress_zstd') as decompress:
            with self.assertRaisesRegex(ValueError, 'row limit'):
                state.handle_frame(wire.MsgType.HISTORY_DATA, data.encode(options.max_block_bytes) + b'x')
            decompress.assert_not_called()
        self.assertEqual(state.snapshot().observed_rows, 0)

    def test_v1_response_fails_only_request_without_retry_and_v2_recovers(self):
        client, connection = self.make_client(respond=False)
        self.addCleanup(client.close)
        original_send = connection.send

        def incompatible_reply(message):
            result = original_send(message)
            if wire.decode_header(message)[2] == wire.MsgType.HISTORY_REQUEST:
                request_id = struct.unpack_from('!I', message, wire.HEADER_SIZE)[0]
                body = struct.pack('!IIBIHHH', request_id, 9001, 1, 0, 0, 1, 0)
                client._dispatch_message(wire.MsgType.HISTORY_RESPONSE, 0, body, 1, connection)
            return result

        connection.send = incompatible_reply
        with mock.patch.object(client._symbol_map, 'code_to_id', return_value=9001):
            with self.assertRaisesRegex(QueryError, 'incompatible V1 response'):
                client._perform_history_query('TEST.US', '1m', 0, 0, 5000, 1)
            self.assertTrue(connection.connected)
            self.assertTrue(client._authenticated)
            self.assertEqual(client._pending_queries, {})
            requests = connection.sent_frames(wire.MsgType.HISTORY_REQUEST)
            self.assertEqual(len(requests), 1)
            protocol.RequestOptions.decode(requests[0][-protocol.REQUEST_OPTIONS_STRUCT.size:])
            self.assertEqual(len(connection.sent_frames(wire.MsgType.HISTORY_CANCEL)), 1)
            connection.send = original_send
            connection.respond = True
            with mock.patch.object(codec, 'decompress_zstd', return_value=self.raw):
                rows = client._perform_history_query('TEST.US', '1m', 0, 0, 5000, 1)
            self.assertEqual([row.timestamp for row in rows], [row[0] for row in self.rows])
            self.assertEqual(len(connection.sent_frames(wire.MsgType.HISTORY_REQUEST)), 2)

    def test_negotiated_v2_fails_when_default_switch_is_off(self):
        client, _ = self.make_client(default_enabled=False)
        with self.assertRaisesRegex(QueryError, 'History V2 is required'):
            client._select_history_v2_request()
        client.close()

    def test_decode_queue_accepts_many_small_frames_within_byte_budget(self):
        work_queue = _HistoryV2DecodeQueue(1024 * 1024)
        payloads = []
        for chunk_seq in range(120):
            compressed = bytes([chunk_seq % 251 + 1]) * (8 * 1024)
            header = protocol.HistoryDataHeader(
                request_id=77,
                chunk_seq=chunk_seq,
                row_count=1,
                uncompressed_size=len(compressed),
                compressed_size=len(compressed),
                first_timestamp_ms=1700000000000 + chunk_seq * 60000,
                last_timestamp_ms=1700000000000 + chunk_seq * 60000,
            )
            payload = header.encode() + compressed
            payloads.append(payload)
            work_queue.put_nowait((protocol.MSG_HISTORY_DATA, payload, 1))

        received = [work_queue.get(timeout=0)[1] for _ in payloads]
        self.assertEqual(received, payloads)

    def test_decode_queue_backpressure_uses_queued_payload_bytes(self):
        work_queue = _HistoryV2DecodeQueue(16)
        work_queue.put_nowait((protocol.MSG_HISTORY_BEGIN, b"12345678", 1))
        work_queue.put_nowait((protocol.MSG_HISTORY_BEGIN, b"abcdefgh", 1))
        with self.assertRaises(queue.Full):
            work_queue.put_nowait((protocol.MSG_HISTORY_BEGIN, b"x", 1))
        self.assertEqual(work_queue.get(timeout=0)[1], b"12345678")
        work_queue.put_nowait((protocol.MSG_HISTORY_BEGIN, b"x", 1))

    def test_decode_queue_overflow_fails_only_the_request(self):
        client, _ = self.make_client(respond=False)
        request_id = 77
        entry = {
            "history_version": 2,
            "connection_generation": 1,
        }
        with client._pending_lock:
            client._pending_queries[request_id] = entry
        client._history_v2_queue = _HistoryV2DecodeQueue(4)
        client._history_v2_queue.put_nowait(
            (protocol.MSG_HISTORY_BEGIN, b"full", 1)
        )

        with mock.patch.object(
            client, "_ensure_history_v2_worker"
        ), mock.patch.object(client, "_fail_history_v2_entry") as fail:
            client._enqueue_history_v2_frame(
                protocol.MSG_HISTORY_BEGIN,
                struct.pack("!I", request_id) + b"x",
                1,
            )

        fail.assert_called_once_with(
            request_id,
            entry,
            "History V2 decode queue is full",
            protocol.CancelReason.BACKPRESSURE,
        )
        with client._pending_lock:
            client._pending_queries.pop(request_id, None)
        client.close()


if __name__ == "__main__":
    unittest.main()
