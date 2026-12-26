import gc
import json
import struct
import tempfile
import threading
import tracemalloc
import unittest
import weakref
from dataclasses import asdict, replace
from unittest.mock import Mock, patch

from rtdata import (API, RtdataClient, Kline, KlineCheckpoint, QueryCancelledError,
                    QueryError, QueryTimeoutError, DisconnectedError)
from rtdata import _history_capabilities as capabilities
from rtdata import _history_v2_protocol as history_v2
from rtdata import _protocol as wire
from rtdata._history_v2_stream import HistoryV2RequestState


def row(timestamp):
    return Kline(timestamp, 1, 1, 1, 1, 1, 1, 0, symbol='TEST.US')


class HistoryDownloadTest(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.client = RtdataClient('offline', symbol_cache_dir=directory.name,
                                   history_cache_dir=directory.name, async_callbacks=False)
        self.addCleanup(self.client.close)
        self.client._authenticated = True
        self.client._history_max_rows = 0
        self.conn = Mock(connected=True, generation=1, reconnecting=False)
        self.client._conn = self.conn
        self.client._history_cache.load_range = Mock(side_effect=AssertionError('cache read'))
        self.client._history_cache.store_range = Mock(side_effect=AssertionError('cache write'))

    def download(self, **kwargs):
        return self.client.iter_kline_pages('TEST.US', '1m', 100, 1000, **kwargs)

    def negotiate(self):
        self.assertTrue(self.client._history_capability.begin_offer(lambda _: True))
        self.assertTrue(self.client._history_capability.handle_ack(
            capabilities.v2_capabilities(capabilities.CapabilityRole.CLOUD).encode()))

    def test_lazy_pages_short_page_does_not_end_and_empty_tail_has_no_coverage(self):
        with patch.object(self.client, '_perform_history_query',
                          side_effect=[[row(100), row(200)], [row(300)], []]) as query:
            download = self.download()
            query.assert_not_called()
            pages = list(download)
        self.assertEqual([len(page.rows) for page in pages], [2, 1, 0])
        self.assertEqual([call.args[2] for call in query.call_args_list], [100, 201, 301])
        self.assertTrue(pages[-1].checkpoint.completed)
        self.assertEqual(pages[-1].checkpoint.next_start_ms, 301)
        self.assertEqual(download.checkpoint.rows_returned, 3)
        self.assertEqual(download.checkpoint.pages_returned, 3)
        for call in query.call_args_list:
            self.assertEqual(call.args[3:5], (1001, 5000))
            self.assertTrue(call.kwargs['bounded_page'])

    def test_total_over_thirty_seconds_with_independent_page_budgets(self):
        now = [0.0]
        durations = iter([20.0, 20.0, 20.0])
        results = iter([[row(100)], [row(500)], []])

        def query(*args, **kwargs):
            self.assertEqual(args[5], 30.0)
            now[0] += next(durations)
            return next(results)

        with patch('rtdata._history_download.time.monotonic', side_effect=lambda: now[0]), \
                patch.object(self.client, '_perform_history_query', side_effect=query):
            download = self.download()
            pages = list(download)
        self.assertEqual(now[0], 60.0)
        self.assertEqual(len(pages), 3)
        self.assertTrue(download.checkpoint.completed)

    def test_total_budget_includes_consumer_pause_and_starts_at_first_next(self):
        now = [100.0]
        with patch('rtdata._history_download.time.monotonic', side_effect=lambda: now[0]), \
                patch.object(self.client, '_perform_history_query', return_value=[row(100)]) as query:
            download = self.download(total_timeout=15)
            now[0] = 200.0
            first = next(download)
            self.assertEqual(query.call_args.args[5], 15.0)
            now[0] = 216.0
            with self.assertRaises(QueryTimeoutError):
                next(download)
            self.assertEqual(query.call_count, 1)
            self.assertEqual(download.checkpoint, first.checkpoint)

    def test_slow_page_and_total_limit_do_not_advance_progress(self):
        for options, duration, expected in [({}, 31, 30), ({'total_timeout': 10}, 11, 10)]:
            with self.subTest(options=options):
                now = [0.0]

                def query(*args, **kwargs):
                    self.assertEqual(args[5], expected)
                    now[0] += duration
                    return [row(100)]

                with patch('rtdata._history_download.time.monotonic', side_effect=lambda: now[0]), \
                        patch.object(self.client, '_perform_history_query', side_effect=query):
                    download = self.download(**options)
                    before = download.checkpoint
                    with self.assertRaises(QueryTimeoutError):
                        next(download)
                    self.assertEqual(download.checkpoint, before)

    def test_failure_resume_and_json_checkpoint_without_repeating_saved_page(self):
        with patch.object(self.client, '_perform_history_query',
                          side_effect=[[row(100), row(200)], QueryError('capacity')]) as query:
            download = self.download()
            first = next(download)
            with self.assertRaisesRegex(QueryError, 'capacity'):
                next(download)
            self.assertEqual(query.call_count, 2)
            self.assertEqual(download.checkpoint, first.checkpoint)
        resume = KlineCheckpoint(**json.loads(json.dumps(asdict(first.checkpoint))))
        with patch.object(self.client, '_perform_history_query', return_value=[row(1000)]) as query:
            page = next(self.download(resume=resume))
        self.assertEqual(query.call_args.args[2], 201)
        self.assertTrue(page.checkpoint.completed)
        self.assertEqual(page.checkpoint.rows_returned, 3)
        self.assertEqual(page.checkpoint.pages_returned, 2)
        with patch.object(self.client, '_perform_history_query') as query:
            self.assertEqual(list(self.download(resume=page.checkpoint)), [])
            query.assert_not_called()

    def test_resume_identity_and_progress_validation(self):
        original = self.download().checkpoint
        for name, value in [('symbol', 'OTHER.US'), ('period', '1d'), ('adjust', 'forward'),
                            ('start_ms', 101), ('end_exclusive_ms', 1002),
                            ('next_start_ms', 99), ('next_start_ms', 1002),
                            ('next_start_ms', 101), ('rows_returned', -1),
                            ('pages_returned', -1), ('pages_returned', True),
                            ('completed', 1)]:
            with self.subTest(name=name, value=value), self.assertRaises(ValueError):
                self.download(resume=replace(original, **{name: value}))
        with self.assertRaises(TypeError):
            self.download(resume=asdict(original))

    def test_invalid_inputs_fail_without_io(self):
        for value in [0, -1, 30.01, float('nan'), float('inf')]:
            with self.subTest(value=value), self.assertRaises(ValueError):
                self.download(page_timeout=value)
        for value in [True, '30']:
            with self.assertRaises(TypeError):
                self.download(page_timeout=value)
        for value in [0, -1, float('inf')]:
            with self.assertRaises(ValueError):
                self.download(total_timeout=value)
        for start, end in [(None, 100), ('', 100), (0, 100), (100, 0), (200, 100)]:
            with self.assertRaises(ValueError):
                self.client.iter_kline_pages('TEST.US', '1m', start, end)
        with self.assertRaises(ValueError):
            self.client.iter_kline_pages('TEST.US', 'unknown', 100, 200)

    def test_invalid_pages_fail_before_progress(self):
        for rows in [[row(99)], [row(1001)], [row(200), row(100)],
                     [row(100), row(100)], [row(100)] * 5001, [row(100.5)]]:
            with self.subTest(length=len(rows)), \
                    patch.object(self.client, '_perform_history_query', return_value=rows):
                download = self.download()
                before = download.checkpoint
                with self.assertRaises(QueryError):
                    next(download)
                self.assertEqual(download.checkpoint, before)

    def test_no_prefetch_or_retained_previous_page(self):
        with patch.object(self.client, '_perform_history_query',
                          side_effect=lambda *a, **k: [row(a[2])]) as query:
            download = self.download()
            page = next(download)
            reference = weakref.ref(page.rows[0])
            self.assertEqual(query.call_count, 1)
            del page
            gc.collect()
            self.assertIsNone(reference())
            next(download)
            self.assertEqual(query.call_count, 2)

    def test_cancel_before_during_after_and_shared_connection_stays_open(self):
        with patch.object(self.client, '_perform_history_query') as query:
            download = self.download()
            download.close()
            with self.assertRaises(QueryCancelledError):
                next(download)
            query.assert_not_called()
        download = self.download()

        def query(*args, **kwargs):
            download.cancel()
            return [row(100)]

        with patch.object(self.client, '_perform_history_query', side_effect=query):
            with self.assertRaises(QueryCancelledError):
                next(download)
            self.assertEqual(download.checkpoint.rows_returned, 0)
        with patch.object(self.client, '_perform_history_query', return_value=[row(100)]):
            download = self.download()
            page = next(download)
            download.cancel()
            with self.assertRaises(QueryCancelledError):
                next(download)
            self.assertEqual(download.checkpoint, page.checkpoint)
        self.conn.close.assert_not_called()

    def test_connection_generation_changes_between_pages_fail_without_replay(self):
        with patch.object(self.client, '_perform_history_query', return_value=[row(100)]) as query:
            download = self.download()
            first = next(download)
            self.conn.generation = 2
            with self.assertRaises(DisconnectedError):
                next(download)
            self.assertEqual(query.call_count, 1)
            self.assertEqual(download.checkpoint, first.checkpoint)

    def test_real_wire_count_is_5000_and_limit_cannot_be_bypassed(self):
        self.negotiate()
        requests = []

        def send(message, generation):
            kind = wire.decode_header(message)[2]
            if kind != wire.MsgType.HISTORY_REQUEST:
                return True
            payload = message[wire.HEADER_SIZE:]
            requests.append(payload)
            request_id = struct.unpack_from('!I', payload)[0]
            options = history_v2.RequestOptions.decode(payload[-history_v2.REQUEST_OPTIONS_STRUCT.size:])
            begin = history_v2.HistoryBegin(request_id=request_id, symbol_id=1, period=1,
                estimated_rows=0, start_time_ms=100, end_time_ms=1001,
                max_block_bytes=options.max_block_bytes)
            finish = history_v2.HistoryEnd(request_id, 0, 0, 0, 0, 0xFFFFFFFF)
            for kind, body in [(wire.MsgType.HISTORY_BEGIN, begin.encode()),
                               (wire.MsgType.HISTORY_END, finish.encode())]:
                self.client._dispatch_message(kind, 0, body, 1, self.conn)
            return True

        self.conn.send_for_generation.side_effect = send
        page = next(self.download())
        self.assertTrue(page.checkpoint.completed)
        self.assertEqual(struct.unpack_from('!I', requests[0], 25)[0], 5000)
        self.assertEqual(requests[0][38], 0)
        self.client._history_max_rows = 5000
        with self.assertRaisesRegex(QueryError, 'unrestricted'):
            next(self.download())
        self.assertEqual(len(requests), 1)

    def test_cancel_active_wire_request_cleans_only_its_request(self):
        self.negotiate()
        sent = threading.Event()
        frames = []

        def send(message, generation):
            kind = wire.decode_header(message)[2]
            frames.append((kind, message[wire.HEADER_SIZE:]))
            if kind == wire.MsgType.HISTORY_REQUEST:
                sent.set()
            return True

        self.conn.send_for_generation.side_effect = send
        download = self.download()
        errors = []

        def consume():
            try:
                next(download)
            except Exception as exc:
                errors.append(exc)

        other = {'event': threading.Event()}
        self.client._pending_queries[999] = other
        worker = threading.Thread(target=consume)
        worker.start()
        try:
            self.assertTrue(sent.wait(2))
            with self.assertRaisesRegex(RuntimeError, 'Concurrent'):
                next(download)
            download.cancel()
            worker.join(2)
            self.assertFalse(worker.is_alive())
            self.assertIsInstance(errors[0], QueryCancelledError)
            cancels = [body for kind, body in frames if kind == wire.MsgType.HISTORY_CANCEL]
            self.assertEqual(len(cancels), 1)
            self.assertEqual(history_v2.HistoryCancel.decode(cancels[0]).reason,
                             history_v2.CancelReason.CLIENT_CANCEL)
            self.assertEqual(self.client._pending_queries, {999: other})
            self.conn.close.assert_not_called()
        finally:
            download.cancel()
            worker.join(2)
            self.client._pending_queries.pop(999, None)

    def test_page_timeout_sends_original_cancel_and_cleans_pending(self):
        self.negotiate()
        self.conn.send_for_generation.return_value = True
        download = self.download(page_timeout=0.05)
        with self.assertRaises(QueryTimeoutError):
            next(download)
        frames = [call.args[0] for call in self.conn.send_for_generation.call_args_list]
        cancels = [message[wire.HEADER_SIZE:] for message in frames
                   if wire.decode_header(message)[2] == wire.MsgType.HISTORY_CANCEL]
        self.assertEqual(len(cancels), 1)
        self.assertEqual(history_v2.HistoryCancel.decode(cancels[0]).reason,
                         history_v2.CancelReason.TIMEOUT)
        self.assertEqual(self.client._pending_queries, {})
        self.assertEqual(download.checkpoint.rows_returned, 0)

    def test_stream_rejects_overflow_before_decompression_or_accumulation(self):
        options = history_v2.RequestOptions()
        state = HistoryV2RequestState(request_id=1, options=options,
                                      capability_generation=1, max_rows=5000)
        state.handle_frame(wire.MsgType.HISTORY_BEGIN,
            history_v2.HistoryBegin(request_id=1, symbol_id=1, period=1,
                estimated_rows=5001, start_time_ms=100, end_time_ms=10000,
                max_block_bytes=options.max_block_bytes).encode())
        compressed = b'not-zstd'
        header = history_v2.HistoryDataHeader(request_id=1, chunk_seq=0,
            row_count=5001, uncompressed_size=100, compressed_size=len(compressed),
            first_timestamp_ms=100, last_timestamp_ms=10000)
        with patch('rtdata._history_v2_stream.codec.decompress_zstd') as decompress:
            with self.assertRaisesRegex(ValueError, 'row limit'):
                state.handle_frame(wire.MsgType.HISTORY_DATA,
                                   header.encode(options.max_block_bytes) + compressed)
            decompress.assert_not_called()
        self.assertEqual(state.snapshot().observed_rows, 0)

    def test_api_does_not_connect_until_first_page_and_preparation_uses_budget(self):
        with patch('rtdata.api.RtdataClient', return_value=self.client):
            api = API('offline')
        self.client._authenticated = False
        now = [0.0]

        def connect(timeout, **kwargs):
            self.assertEqual(timeout, 10)
            now[0] = 5.0
            self.client._authenticated = True

        with patch('rtdata._history_download.time.monotonic', side_effect=lambda: now[0]), \
                patch.object(self.client, 'connect', side_effect=connect) as connection, \
                patch.object(self.client, '_perform_history_query', return_value=[]) as query:
            download = api.iter_kline_pages('TEST.US', '1m', 100, 1000, page_timeout=10)
            connection.assert_not_called()
            next(download)
            self.assertEqual(query.call_args.args[5], 5)

    def test_connection_discovery_and_tcp_share_one_absolute_budget(self):
        now = [0.0]
        self.client._api_url = 'https://discovery.invalid'
        self.client._conn = None

        def discover(*args, **kwargs):
            self.assertEqual(kwargs['timeout'], 10)
            now[0] = 4.0
            return dict(tcp_host='127.0.0.1', tcp_port=1234, symbol_map_version=1)

        def fetch(*args, **kwargs):
            self.assertEqual(kwargs['timeout'], 6)
            now[0] = 8.0
            return {1: 'TEST.US'}, 1

        def tcp_connect(timeout):
            self.assertEqual(timeout, 2)
            now[0] = 11.0

        self.conn.connect.side_effect = tcp_connect
        with patch('rtdata.client.time.monotonic', side_effect=lambda: now[0]), \
                patch('rtdata._discovery.discover_endpoint', side_effect=discover), \
                patch('rtdata._discovery.fetch_symbol_map', side_effect=fetch), \
                patch('rtdata.client.Connection', return_value=self.conn):
            with self.assertRaises(QueryTimeoutError):
                self.client.connect(timeout=10, _deadline=10)
        self.conn.close.assert_called_once_with(wait=False)
        self.conn.start_recv_loop.assert_not_called()

    def test_interrupted_send_cancels_and_removes_pending_without_closing_tcp(self):
        self.negotiate()
        frames = []

        def send(message, generation):
            kind = wire.decode_header(message)[2]
            frames.append(kind)
            if kind == wire.MsgType.HISTORY_REQUEST:
                raise KeyboardInterrupt()
            return True

        self.conn.send_for_generation.side_effect = send
        download = self.download()
        with self.assertRaises(KeyboardInterrupt):
            next(download)
        self.assertEqual(self.client._pending_queries, {})
        self.assertEqual(frames.count(wire.MsgType.HISTORY_CANCEL), 1)
        self.conn.close.assert_not_called()
        self.assertEqual(list(download), [])

    def test_token_limit_changed_during_negotiation_is_checked_before_send(self):
        self.negotiate()

        def settle(timeout):
            self.client._history_max_rows = 5000
            return True

        with patch.object(self.client._history_capability, 'wait_until_settled', side_effect=settle):
            with self.assertRaisesRegex(QueryError, 'unrestricted'):
                self.client._perform_history_query('TEST.US', '1m', 100, 1001, 5000, 1,
                                                   bounded_page=True)
        self.conn.send_for_generation.assert_not_called()

    def test_invalid_request_encoding_does_not_leave_pending(self):
        self.negotiate()
        download = self.client.iter_kline_pages('X' * 65536, '1m', 100, 1000)
        with self.assertRaises(struct.error):
            next(download)
        self.assertEqual(self.client._pending_queries, {})
        self.conn.send_for_generation.assert_not_called()

    def test_forty_full_pages_keep_client_memory_bounded(self):
        now = [0.0]
        page_count = [0]

        def query(symbol, period, start, end, count, timeout, **kwargs):
            self.assertEqual((count, timeout), (5000, 30))
            now[0] += 1
            page_count[0] += 1
            return [row(timestamp) for timestamp in range(start, start + count)]

        with patch('rtdata._history_download.time.monotonic', side_effect=lambda: now[0]), \
                patch.object(self.client, '_perform_history_query', new=query):
            download = self.client.iter_kline_pages('TEST.US', '1m', 100, 200099)
            tracemalloc.start()
            try:
                for page in download:
                    self.assertEqual(len(page.rows), 5000)
                    del page
                _, peak = tracemalloc.get_traced_memory()
            finally:
                tracemalloc.stop()
        self.assertEqual(page_count[0], 40)
        self.assertEqual(download.checkpoint.rows_returned, 200000)
        self.assertTrue(download.checkpoint.completed)
        self.assertLess(peak, 8 * 1024 * 1024)

    def test_generation_reset_during_first_negotiation_is_not_adopted(self):
        def settle(timeout):
            self.client._history_capability.reset('replacement')
            return True

        with patch.object(self.client._history_capability, 'wait_until_settled', side_effect=settle), \
                patch.object(self.client, '_perform_history_query') as query:
            with self.assertRaises(DisconnectedError):
                next(self.download())
            query.assert_not_called()


if __name__ == '__main__':
    unittest.main()
