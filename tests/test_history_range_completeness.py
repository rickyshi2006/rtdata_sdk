import tempfile
import unittest
from unittest import mock

from rtdata import Kline, RtdataClient
from rtdata.exceptions import QueryError, QueryTimeoutError


def make_kline(timestamp: int) -> Kline:
    return Kline(
        timestamp=timestamp,
        open=1.0,
        high=2.0,
        low=0.5,
        close=1.5,
        volume=10,
        turnover=20.0,
        open_interest=0,
        symbol="TEST.US",
    )


class HistoryRangeCompletenessTest(unittest.TestCase):
    def setUp(self):
        original = RtdataClient.__init__

        def unlimited(client, *args, **kwargs):
            original(client, *args, **kwargs)
            client._history_max_rows = 0

        self.patch = mock.patch.object(RtdataClient, '__init__', unlimited)
        self.patch.start()
        self.addCleanup(self.patch.stop)

    def test_each_page_gets_its_own_budget_even_when_total_exceeds_thirty_seconds(self):
        for cache in (False, True):
            with self.subTest(cache=cache), tempfile.TemporaryDirectory() as directory:
                client = RtdataClient('test', symbol_cache_dir=directory,
                                      history_cache_dir=directory, history_cache_enabled=cache,
                                      async_callbacks=False)
                self.addCleanup(client.close)
                now = [100.0]
                budgets = []

                def fetch(_symbol, _period, start, end, count, timeout, adjust='none'):
                    budgets.append(timeout)
                    self.assertEqual(count, 5000)
                    now[0] += 20.0
                    return [make_kline(start)]

                with mock.patch('rtdata.client.time.monotonic', side_effect=lambda: now[0]), \
                        mock.patch.object(client, '_perform_history_query', side_effect=fetch):
                    result = client.get_kline('TEST.US', '1m', start=100, end=102)
                self.assertIsInstance(result, list)
                self.assertEqual([r.timestamp for r in result], [100, 101, 102])
                self.assertEqual(budgets, [30.0] * 3)
                self.assertEqual(now[0], 160.0)

    def test_first_page_includes_history_channel_open_time_only_once(self):
        client = RtdataClient('test', history_cache_enabled=False, async_callbacks=False)
        self.addCleanup(client.close)
        now = [0.0]
        budgets = []

        def open_channel(deadline):
            self.assertEqual(deadline, 30.0)
            now[0] = 7.0
            return None

        def fetch(_symbol, _period, start, end, count, timeout, adjust='none'):
            budgets.append(timeout)
            now[0] += 20
            return [make_kline(start)]

        with mock.patch('rtdata.client.time.monotonic', side_effect=lambda: now[0]), \
                mock.patch.object(client, '_get_history_channel', side_effect=open_channel), \
                mock.patch.object(client, '_perform_history_query', side_effect=fetch):
            result = client.get_kline('TEST.US', '1m', start=100, end=101)
        self.assertEqual(budgets, [23.0, 30.0])
        self.assertEqual([r.timestamp for r in result], [100, 101])

    def test_slow_later_page_times_out_and_does_not_cache_its_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            client = RtdataClient('test', symbol_cache_dir=directory,
                                  history_cache_dir=directory, async_callbacks=False)
            self.addCleanup(client.close)
            now = [0.0]
            calls = []

            def fetch(_symbol, _period, start, end, count, timeout, adjust='none'):
                calls.append((start, timeout))
                now[0] += 20 if start == 100 else 31
                return [make_kline(start)]

            with mock.patch('rtdata.client.time.monotonic', side_effect=lambda: now[0]), \
                    mock.patch.object(client, '_perform_history_query', side_effect=fetch):
                with self.assertRaises(QueryTimeoutError):
                    client.get_kline('TEST.US', '1m', start=100, end=102)
            self.assertEqual(calls, [(100, 30.0), (101, 30.0)])
            cached = client._history_cache.load_range('TEST.US', '1m', 'none', 100, 102)
            self.assertEqual([r[0] for r in cached], [100])
            self.assertEqual(client._history_cache.get_missing_ranges(
                'TEST.US', '1m', 'none', 100, 103), [(101, 103)])

    def test_cache_write_and_multiple_missing_ranges_do_not_consume_next_page_budget(self):
        with tempfile.TemporaryDirectory() as directory:
            client = RtdataClient('test', symbol_cache_dir=directory,
                                  history_cache_dir=directory, async_callbacks=False)
            self.addCleanup(client.close)
            cache = client._history_cache
            cache.store_range('TEST.US', '1m', 'none', 102, 104,
                              [(r.timestamp, r.open, r.high, r.low, r.close, r.volume,
                                r.turnover, r.open_interest) for r in [make_kline(102), make_kline(103)]])
            now = [0.0]
            calls = []
            store = cache.store_range

            def delayed_store(*args):
                store(*args)
                now[0] += 40

            def fetch(_symbol, _period, start, end, count, timeout, adjust='none'):
                self.assertEqual(timeout, 30)
                calls.append((start, end))
                now[0] += 20
                return [make_kline(start)]

            with mock.patch('rtdata.client.time.monotonic', side_effect=lambda: now[0]), \
                    mock.patch.object(client, '_perform_history_query', side_effect=fetch), \
                    mock.patch.object(cache, 'store_range', side_effect=delayed_store):
                result = client.get_kline('TEST.US', '1m', start=100, end=105)
            self.assertEqual([r.timestamp for r in result], list(range(100, 106)))
            self.assertEqual(calls, [(100, 102), (101, 102), (104, 106), (105, 106)])
            with mock.patch.object(client, '_perform_history_query', side_effect=AssertionError('cache miss')):
                self.assertEqual(client.get_kline('TEST.US', '1m', start=100, end=105), result)

    def test_default_disk_cache_survives_new_client_and_skips_repeated_download(self):
        with tempfile.TemporaryDirectory() as directory:
            for call in range(2):
                client = RtdataClient('test', symbol_cache_dir=directory,
                                      history_cache_dir=directory, async_callbacks=False)
                self.addCleanup(client.close)
                self.assertTrue(client._history_cache.enabled)
                response = [make_kline(100), make_kline(101)]
                with mock.patch.object(client, '_perform_history_query', return_value=response) as query:
                    result = client.get_kline('TEST.US', '1m', start=100, end=101)
                self.assertEqual(result, response)
                self.assertEqual(query.call_count, 1 if call == 0 else 0)

    def test_default_cache_tail_refresh_still_queries_only_recent_window(self):
        with tempfile.TemporaryDirectory() as directory:
            client = RtdataClient('test', symbol_cache_dir=directory,
                                  history_cache_dir=directory, async_callbacks=False)
            self.addCleanup(client.close)
            start = 1_700_000_000_000
            end_exclusive = start + 180_000
            cached = [(t, 1., 2., .5, 1.5, 10, None, None)
                      for t in range(start, end_exclusive, 60000)]
            with mock.patch.object(client._history_cache, '_now_ms', return_value=end_exclusive):
                client._history_cache.store_range('TEST.US', '1m', 'none', start, end_exclusive, cached)
                with mock.patch.object(client, '_perform_history_query', side_effect=[
                        [make_kline(start + 120000)], []]) as query:
                    result = client.get_kline('TEST.US', '1m', start=start, end=end_exclusive - 1)
            self.assertEqual([r.timestamp for r in result], [start, start + 60000, start + 120000])
            self.assertEqual(query.call_args_list[0].args[2:4], (start + 120000, end_exclusive))

    def test_oversized_page_is_rejected_before_cache_write(self):
        with tempfile.TemporaryDirectory() as directory:
            client = RtdataClient('test', symbol_cache_dir=directory,
                                  history_cache_dir=directory, async_callbacks=False)
            self.addCleanup(client.close)
            with mock.patch.object(client, '_perform_history_query',
                                   return_value=[make_kline(t) for t in range(100, 5101)]), \
                    mock.patch.object(client._history_cache, 'store_range') as store:
                with self.assertRaisesRegex(QueryError, 'page limit'):
                    client.get_kline('TEST.US', '1m', start=100, end=6000)
                store.assert_not_called()

    def test_invalid_page_timeout_is_rejected(self):
        client = RtdataClient('test', history_cache_enabled=False, async_callbacks=False)
        self.addCleanup(client.close)
        for timeout in (0, -1, float('nan'), float('inf')):
            with self.subTest(timeout=timeout), self.assertRaises(ValueError):
                client.get_kline('TEST.US', start=100, end=101, timeout=timeout)
        for timeout in (True, '30', None):
            with self.subTest(timeout=timeout), self.assertRaises(TypeError):
                client.get_kline('TEST.US', start=100, end=101, timeout=timeout)

    def test_inclusive_end_survives_half_open_upstream_and_cache(self):
        for cache in (False, True):
            for end in (100, 104):
                with self.subTest(cache=cache, end=end), tempfile.TemporaryDirectory() as directory:
                    client = RtdataClient(token='test', symbol_cache_dir=directory,
                                          history_cache_dir=directory, history_cache_enabled=cache)
                    calls = []

                    def fetch(_symbol, _period, start_ms, end_ms, max_count, _timeout, adjust='none'):
                        calls.append((start_ms, end_ms))
                        return [make_kline(t) for t in range(99, 106)
                                if start_ms <= t < end_ms][:max_count]

                    client._perform_history_query = fetch
                    with mock.patch('rtdata.client.HISTORY_DEFAULT_PAGE_ROWS', 2):
                        rows = client.get_kline('TEST.US', '1m', start=100, end=end)
                        self.assertEqual([row.timestamp for row in rows], list(range(100, end + 1)))
                        self.assertTrue(all(bound == end + 1 for _, bound in calls))
                        if cache:
                            client._perform_history_query = mock.Mock(side_effect=AssertionError('cache miss'))
                            self.assertEqual(client.get_kline('TEST.US', '1m', start=100, end=end), rows)

    def test_range_without_cache_pages_until_server_returns_empty(self):
        client = RtdataClient(
            token="test",
            history_cache_enabled=False,
            async_callbacks=False,
        )
        starts = []

        def fetch(_symbol, _period, start_ms, _end_ms, max_count,
                  _timeout, adjust="none"):
            self.assertEqual(max_count, 2)
            self.assertEqual(adjust, "none")
            starts.append(start_ms)
            pages = {
                100: [make_kline(100), make_kline(101)],
                102: [make_kline(102), make_kline(103)],
                104: [],
            }
            return pages[start_ms]

        client._perform_history_query = fetch
        with mock.patch("rtdata.client.HISTORY_DEFAULT_PAGE_ROWS", 2):
            rows = client.get_kline("TEST.US", "1m", start=100, end=109)

        self.assertEqual([row.timestamp for row in rows], [100, 101, 102, 103])
        self.assertEqual(starts, [100, 102, 104])

    def test_failed_later_page_does_not_cover_unfetched_cache_range(self):
        with tempfile.TemporaryDirectory() as cache_dir:
            client = RtdataClient(
                token="test",
                history_cache_dir=cache_dir,
                history_cache_enabled=True,
                async_callbacks=False,
            )

            def fetch(_symbol, _period, start_ms, _end_ms, _max_count,
                      _timeout, adjust="none"):
                if start_ms == 100:
                    return [make_kline(100), make_kline(101)]
                raise QueryError("injected second-page failure")

            client._perform_history_query = fetch
            with mock.patch("rtdata.client.HISTORY_DEFAULT_PAGE_ROWS", 2):
                with self.assertRaisesRegex(QueryError, "second-page failure"):
                    client.get_kline("TEST.US", "1m", start=100, end=109)

            cached = client._history_cache.load_range(
                "TEST.US", "1m", "none", 100, 109)
            missing = client._history_cache.get_missing_ranges(
                "TEST.US", "1m", "none", 100, 110)

            self.assertEqual([row[0] for row in cached], [100, 101])
            self.assertEqual(missing, [(102, 110)])

    def test_empty_tail_is_not_mislabeled_as_cached_data_coverage(self):
        with tempfile.TemporaryDirectory() as cache_dir:
            client = RtdataClient(
                token="test",
                history_cache_dir=cache_dir,
                history_cache_enabled=True,
                async_callbacks=False,
            )
            starts = []

            def fetch(_symbol, _period, start_ms, _end_ms, _max_count,
                      _timeout, adjust="none"):
                starts.append(start_ms)
                if start_ms == 100:
                    return [make_kline(100), make_kline(101)]
                return []

            client._perform_history_query = fetch
            with mock.patch("rtdata.client.HISTORY_DEFAULT_PAGE_ROWS", 2):
                rows = client.get_kline("TEST.US", "1m", start=100, end=109)

            missing = client._history_cache.get_missing_ranges(
                "TEST.US", "1m", "none", 100, 110)
            self.assertEqual([row.timestamp for row in rows], [100, 101])
            self.assertEqual(starts, [100, 102])
            self.assertEqual(missing, [(102, 110)])

    def test_non_increasing_page_is_rejected_before_cache_write(self):
        with tempfile.TemporaryDirectory() as cache_dir:
            client = RtdataClient(
                token="test",
                history_cache_dir=cache_dir,
                history_cache_enabled=True,
                async_callbacks=False,
            )
            client._perform_history_query = mock.Mock(return_value=[
                make_kline(101),
                make_kline(100),
            ])

            with mock.patch("rtdata.client.HISTORY_DEFAULT_PAGE_ROWS", 2):
                with self.assertRaisesRegex(QueryError, "non-increasing"):
                    client.get_kline("TEST.US", "1m", start=100, end=109)

            missing = client._history_cache.get_missing_ranges(
                "TEST.US", "1m", "none", 100, 110)
            self.assertEqual(missing, [(100, 110)])


if __name__ == "__main__":
    unittest.main()
