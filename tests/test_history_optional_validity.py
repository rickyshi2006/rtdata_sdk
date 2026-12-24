import math
import struct
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest import mock

from rtdata import _history_capabilities as capabilities
from rtdata import _history_v2_codec as codec
from rtdata import _history_v2_protocol as protocol
from rtdata._history_segment_cache import HistorySegmentCache, HEADER_STRUCT, RECORD_STRUCT
from rtdata._history_v2_stream import HistoryV2RequestState
from rtdata.models import Kline


class HistoryOptionalValidityTest(unittest.TestCase):
    def setUp(self):
        self.rows = [
            (1000 + i, 1., 2., 0., 1., 100 + i,
             (0. if i == 0 else 4294967296.) if i % 2 == 0 else None,
             (0 if i == 0 else 1938) if i % 3 == 0 else None)
            for i in range(19)
        ]

    def encode(self, mask=255):
        return codec.encode_columnar_block(self.rows, column_flags=mask, optional_validity=True)

    def test_masks_missing_zero_and_values(self):
        for mask in (63, 127, 191, 255):
            if mask == 63:
                encoded = codec.encode_columnar_block(self.rows)
            else:
                encoded = self.encode(mask)
            decoded = codec.decode_columnar_block(
                encoded.uncompressed, len(self.rows), expected_columns=mask,
                optional_validity=mask != 63,
            )
            for expected, actual in zip(self.rows, decoded):
                self.assertEqual(actual[:6], expected[:6])
                self.assertEqual(actual[6], expected[6] if mask & 64 else None)
                self.assertEqual(actual[7], expected[7] if mask & 128 else None)
            self.assertEqual(Kline(*decoded[1]).turnover, None)
        self.assertEqual(codec.decode_columnar_block(self.encode().uncompressed, 19, optional_validity=True)[0][6:], (0., 0))

    def test_negotiation_column_scope_and_lengths(self):
        raw = self.encode().uncompressed
        with self.assertRaisesRegex(ValueError, 'selection mismatch'):
            codec.decode_columnar_block(raw, 19)
        with self.assertRaisesRegex(ValueError, 'differ from BEGIN'):
            codec.decode_columnar_block(raw, 19, expected_columns=127, optional_validity=True)
        for payload in (raw[:-1], raw + b'\0'):
            with self.assertRaisesRegex(ValueError, 'length mismatch'):
                codec.decode_columnar_block(payload, 19, optional_validity=True)
        with self.assertRaisesRegex(ValueError, 'not negotiated'):
            codec.encode_columnar_block(self.rows, column_flags=255)
        invalid = bytearray(raw)
        invalid[15] = 2
        with self.assertRaisesRegex(ValueError, 'header'):
            codec.decode_columnar_block(invalid, 19, optional_validity=True)

    def test_padding_tail_and_invalid_values(self):
        raw = self.encode().uncompressed
        header = protocol.HistoryColumnsHeader.decode(raw)
        amount = 16 + header.timestamp_bytes + 19 * 24
        oi = amount + 19 * 8
        for offset, bits in ((amount + 8, 1), (amount + 8, 1 << 63), (oi + 8, 1),
                             (amount, 0x7FF0000000000000), (amount, 0xBFF0000000000000),
                             (oi, 1 << 63)):
            invalid = bytearray(raw)
            struct.pack_into('<Q', invalid, offset, bits)
            with self.assertRaisesRegex(ValueError, 'padding|invalid'):
                codec.decode_columnar_block(invalid, 19, optional_validity=True)
        for offset in (-1, -4):
            invalid = bytearray(raw)
            invalid[offset] |= 0x80
            with self.assertRaisesRegex(ValueError, 'tail bits'):
                codec.decode_columnar_block(invalid, 19, optional_validity=True)

    def test_capability_explicit_roles_and_intersection(self):
        cloud = capabilities.v2_capabilities(capabilities.CapabilityRole.CLOUD)
        client = capabilities.v2_capabilities(capabilities.CapabilityRole.RTDATA)
        producer = capabilities.v2_capabilities(capabilities.CapabilityRole.PRODUCER)
        self.assertTrue(cloud.feature_mask & protocol.FEATURE_OPTIONAL_VALIDITY)
        self.assertTrue(client.feature_mask & protocol.FEATURE_OPTIONAL_VALIDITY)
        self.assertFalse(producer.feature_mask & protocol.FEATURE_OPTIONAL_VALIDITY)
        self.assertFalse(capabilities.intersect_capabilities(cloud, producer, cloud.role).feature_mask & protocol.FEATURE_OPTIONAL_VALIDITY)

    @unittest.skipUnless(codec.zstd_available(), 'zstandard is not installed')
    def test_stream_cross_chunk_counters_and_none(self):
        options = protocol.RequestOptions(selected_features=protocol.REQUIRED_FEATURES | protocol.FEATURE_OPTIONAL_VALIDITY)
        begin = protocol.HistoryBegin(7, 42, 1, 19, 1000, 10000, column_flags=255,
                                      flags=5 | protocol.BEGIN_FLAG_OPTIONAL_VALIDITY)
        state = HistoryV2RequestState(request_id=7, options=options, capability_generation=1)
        state.handle_frame(protocol.MSG_HISTORY_BEGIN, begin.encode())
        raw_total = compressed_total = 0
        for seq, rows in enumerate((self.rows[:9], self.rows[9:])):
            encoded = codec.encode_columnar_block(rows, column_flags=255, optional_validity=True)
            data = protocol.HistoryDataHeader(7, seq, len(rows), len(encoded.uncompressed), len(encoded.compressed), rows[0][0], rows[-1][0])
            payload = data.encode() + encoded.compressed
            result = state.handle_frame(protocol.MSG_HISTORY_DATA, payload)
            self.assertEqual(result.window_grant_bytes, len(payload) + protocol.OUTER_HEADER_SIZE)
            raw_total += len(encoded.uncompressed)
            compressed_total += len(encoded.compressed)
        state.handle_frame(protocol.MSG_HISTORY_END, protocol.HistoryEnd(7, 19, raw_total, compressed_total, 2, 1).encode())
        self.assertEqual(state.take_rows(), self.rows)

    def test_begin_without_negotiation_or_optional_columns_rejected(self):
        begin = protocol.HistoryBegin(7, 42, 1, 0, 1000, 10000, column_flags=255, flags=13)
        state = HistoryV2RequestState(request_id=7, options=protocol.RequestOptions(), capability_generation=1)
        with self.assertRaisesRegex(ValueError, 'not negotiated'):
            state.handle_frame(protocol.MSG_HISTORY_BEGIN, begin.encode())
        with self.assertRaisesRegex(ValueError, 'flags'):
            replace(begin, column_flags=63).encode()

    def test_stream_rejects_block_columns_or_validity_mode_change(self):
        options = protocol.RequestOptions(selected_features=protocol.REQUIRED_FEATURES | protocol.FEATURE_OPTIONAL_VALIDITY)
        for mask, validity in ((127, True), (255, False)):
            state = HistoryV2RequestState(request_id=7, options=options, capability_generation=1)
            begin = protocol.HistoryBegin(7, 42, 1, 1, 1000, 10000, column_flags=255, flags=13)
            state.handle_frame(protocol.MSG_HISTORY_BEGIN, begin.encode())
            raw = codec.encode_columnar_block([self.rows[0]], column_flags=mask, optional_validity=validity).uncompressed
            data = protocol.HistoryDataHeader(7, 0, 1, len(raw), 1, 1000, 1000).encode() + b'x'
            with mock.patch.object(codec, 'decompress_zstd', return_value=raw):
                with self.assertRaisesRegex(ValueError, 'differ from BEGIN|selection mismatch'):
                    state.handle_frame(protocol.MSG_HISTORY_DATA, data)
            self.assertEqual(state.snapshot().observed_rows, 0)

    def test_cache_reload_latest_compaction_and_old_namespace(self):
        with tempfile.TemporaryDirectory() as tmp:
            old = Path(tmp) / 'history_utc_v1'
            old.mkdir()
            marker = old / 'evidence'
            marker.write_bytes(b'old-zero-cache')
            cache = HistorySegmentCache(tmp, tail_refresh_bars=0)
            self.assertEqual(RECORD_STRUCT.size, 65)
            cache.store_range('TEST.US', '1m', 'none', 1000, 10000, self.rows[:10])
            cache.store_range('TEST.US', '1m', 'none', 1000, 10000, self.rows[9:])
            fresh = HistorySegmentCache(tmp, tail_refresh_bars=0)
            self.assertEqual(fresh.load_range('TEST.US', '1m', 'none', 1000, 10000), self.rows)
            self.assertEqual(fresh.load_range('TEST.US', '1m', 'none', 1000, 10000, latest_limit=3), self.rows[-3:])
            series = fresh._series_dir('TEST.US', '1m', 'none')
            self.assertEqual(len(list((series / 'segments').glob('*.rtk'))), 1)
            self.assertEqual(marker.read_bytes(), b'old-zero-cache')

    def test_cache_rejects_bad_presence_padding_and_values(self):
        with tempfile.TemporaryDirectory() as tmp:
            cache = HistorySegmentCache(tmp)
            path = Path(tmp) / 'test.rtk'
            for offset, bits, width in ((64, 1, 1), (48, 1, 8), (48, 1 << 63, 8), (56, 1, 8)):
                cache._write_segment(path, [self.rows[1]], 1000, 10000)
                with path.open('r+b') as fp:
                    fp.seek(HEADER_STRUCT.size + offset)
                    fp.write(bits.to_bytes(width, 'little'))
                with self.assertRaisesRegex(ValueError, 'presence|padding'):
                    cache._read_segment(path, 1000, 10000)
            with self.assertRaisesRegex(ValueError, 'optional value'):
                cache._normalize_rows([(*self.rows[0][:6], math.inf, 0)])


if __name__ == '__main__':
    unittest.main()
