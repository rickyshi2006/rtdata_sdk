"""品种目录压缩、条件下载和本地缓存回归。"""
import gzip
import io
import json
import tempfile
import threading
import unittest
from email.message import Message
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from rtdata import _discovery as discovery
from rtdata._symbol_map import SymbolMap
from rtdata.exceptions import DiscoveryError
from rtdata.client import RtdataClient


class Response(io.BytesIO):
    def __init__(self, body, encoding=None, length=None):
        super().__init__(body)
        self.headers = Message()
        if encoding is not None:
            self.headers['Content-Encoding'] = encoding
        if length is not None:
            self.headers['Content-Length'] = str(length)


class SymbolMapCompressionTest(unittest.TestCase):
    body = b'{"version":7,"symbols":{"1":"AAA.TEST","2":"BBB.TEST"}}'

    def test_identity_and_gzip_have_identical_mapping(self):
        for encoding in (None, 'identity', 'gzip'):
            raw = gzip.compress(self.body) if encoding == 'gzip' else self.body
            with patch.object(discovery, '_urlopen_with_retry',
                    return_value=Response(raw, encoding, len(raw))) as send:
                result = discovery.fetch_symbol_map('http://gateway.invalid', 'synthetic', local_version=6)
            self.assertEqual(result, ({1: 'AAA.TEST', 2: 'BBB.TEST'}, 7))
            request = send.call_args.args[0]
            self.assertEqual(request.get_header('Accept-encoding'), 'gzip')
            self.assertEqual(request.get_header('Authorization'), 'Bearer synthetic')
            self.assertTrue(request.full_url.endswith('?version=6'))

    def test_corruption_and_limits_fail_without_retry(self):
        packed = gzip.compress(self.body)
        bad_crc = bytearray(packed)
        bad_crc[-8] ^= 1
        for body, encoding, length in ((packed[:-1], 'gzip', None),
                (bytes(bad_crc), 'gzip', None), (packed + b'x', 'gzip', None),
                (packed + packed, 'gzip', None), (self.body, 'br', None),
                (self.body, None, len(self.body) + 1), (b'x', None, -1)):
            with self.subTest(encoding=encoding, size=len(body)):
                with patch.object(discovery, '_urlopen_with_retry',
                        return_value=Response(body, encoding, length)) as send:
                    with self.assertRaises(DiscoveryError):
                        discovery.fetch_symbol_map('http://gateway.invalid', 'synthetic')
                self.assertEqual(send.call_count, 1)
        for raw, encoding in ((b'x' * 129, None), (gzip.compress(b'x' * 129), 'gzip')):
            with patch.object(discovery, '_SYMBOL_MAP_MAX_BYTES', 128), patch.object(
                    discovery, '_urlopen_with_retry', return_value=Response(raw, encoding)):
                with self.assertRaisesRegex(DiscoveryError, 'size limit'):
                    discovery.fetch_symbol_map('http://gateway.invalid', 'synthetic')

    def test_actual_http_auth_and_conditional_response(self):
        body = self.body
        requests = []

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                requests.append((self.path, self.headers.get('Accept-Encoding')))
                if self.headers.get('Authorization') != 'Bearer synthetic':
                    self.send_response(401)
                    payload = b'{"error":"Unauthorized"}'
                elif self.path.endswith('?version=7'):
                    self.send_response(304)
                    payload = b''
                else:
                    self.send_response(200)
                    self.send_header('Content-Encoding', 'gzip')
                    payload = gzip.compress(body)
                self.send_header('Content-Length', str(len(payload)))
                self.end_headers()
                self.wfile.write(payload)

            def log_message(self, *args):
                pass

        server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        thread = threading.Thread(target=server.serve_forever)
        thread.start()
        try:
            url = f'http://127.0.0.1:{server.server_port}'
            self.assertEqual(discovery.fetch_symbol_map(url, 'synthetic'),
                ({1: 'AAA.TEST', 2: 'BBB.TEST'}, 7))
            self.assertEqual(discovery.fetch_symbol_map(url, 'synthetic', 7), (None, 7))
            with self.assertRaisesRegex(DiscoveryError, 'HTTP 401'):
                discovery.fetch_symbol_map(url, 'invalid')
            self.assertTrue(all(encoding == 'gzip' for _, encoding in requests))
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=2)

    def test_cache_preserves_format_without_building_string_key_copy(self):
        with tempfile.TemporaryDirectory() as directory:
            symbols = SymbolMap(directory)
            mapping = {1: 'AAA.TEST', 2: '报价.TEST'}
            real_dump = json.dumps
            seen = []

            def dump(data, **kwargs):
                seen.append(data['symbols'] is mapping)
                return real_dump(data, **kwargs)

            with patch('rtdata._symbol_map.json.dumps', side_effect=dump), patch(
                    'rtdata._symbol_map.os.fsync') as sync:
                symbols.update_from_dict(mapping, 7)
            sync.assert_not_called()
            self.assertEqual(seen, [True])
            path = Path(directory) / 'symbol_map.json'
            data = json.loads(path.read_bytes())
            self.assertEqual(data, {'version': 7, 'symbols': {'1': 'AAA.TEST', '2': '报价.TEST'}})
            self.assertEqual(list(Path(directory).iterdir()), [path])
            other = SymbolMap(directory)
            self.assertTrue(other.load_cache())
            self.assertEqual(other.version, 7)
            self.assertEqual(other.code_to_id('报价.TEST'), 2)

    def test_failed_atomic_replacement_preserves_previous_cache(self):
        with tempfile.TemporaryDirectory() as directory:
            symbols = SymbolMap(directory)
            symbols.update_from_dict({1: 'AAA.TEST'}, 7)
            path = Path(directory) / 'symbol_map.json'
            previous = path.read_bytes()
            with patch('rtdata._symbol_map.os.replace', side_effect=OSError('synthetic')):
                symbols.update_from_dict({2: 'BBB.TEST'}, 8)
            self.assertEqual(path.read_bytes(), previous)
            self.assertEqual(list(Path(directory).iterdir()), [path])
            self.assertEqual(symbols.code_to_id('BBB.TEST'), 2)

    def test_legacy_cache_remains_readable_and_invalid_cache_does_not_replace_memory(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / 'symbol_map.json'
            path.write_text('{"1":"AAA.TEST"}', encoding='utf-8')
            symbols = SymbolMap(directory)
            self.assertTrue(symbols.load_cache())
            self.assertEqual(symbols.version, 0)
            path.write_text('{', encoding='utf-8')
            self.assertFalse(symbols.load_cache())
            self.assertEqual(symbols.code_to_id('AAA.TEST'), 1)

    def test_connection_reuses_memory_and_still_checks_remote_version(self):
        class StopDiscovery(Exception):
            pass

        with tempfile.TemporaryDirectory() as directory:
            client = RtdataClient('synthetic', api_url='http://gateway.invalid',
                symbol_cache_dir=directory, async_callbacks=False)
            client._symbol_map.update_from_dict({1: 'AAA.TEST'}, 7)
            with patch.object(client._symbol_map, 'load_cache') as load, patch.object(
                    client, '_do_discovery', side_effect=StopDiscovery) as discover:
                with self.assertRaises(StopDiscovery):
                    client.connect()
            load.assert_not_called()
            discover.assert_called_once()
            empty = RtdataClient('synthetic', api_url='http://gateway.invalid',
                symbol_cache_dir=directory, async_callbacks=False)
            with patch.object(empty._symbol_map, 'load_cache', wraps=empty._symbol_map.load_cache) as load, patch.object(
                    empty, '_do_discovery', side_effect=StopDiscovery):
                with self.assertRaises(StopDiscovery):
                    empty.connect()
            load.assert_called_once()
            self.assertEqual(empty._symbol_map.version, 7)

    def test_discovery_only_fetches_changed_or_missing_directory(self):
        with tempfile.TemporaryDirectory() as directory:
            client = RtdataClient('synthetic', api_url='http://gateway.invalid',
                symbol_cache_dir=directory, async_callbacks=False)
            client._symbol_map.update_from_dict({1: 'AAA.TEST'}, 7)
            info = dict(tcp_host='127.0.0.1', tcp_port=9100, symbol_map_version=7)
            with patch.object(discovery, 'discover_endpoint', return_value=info), patch.object(
                    discovery, 'fetch_symbol_map') as fetch:
                client._do_discovery(10)
            fetch.assert_not_called()
            info['symbol_map_version'] = 8
            with patch.object(discovery, 'discover_endpoint', return_value=info), patch.object(
                    discovery, 'fetch_symbol_map', return_value=({2: 'BBB.TEST'}, 8)) as fetch:
                client._do_discovery(10)
            self.assertEqual(fetch.call_args.kwargs['local_version'], 7)
            self.assertEqual(client._symbol_map.version, 8)
            self.assertEqual(client._symbol_map.code_to_id('BBB.TEST'), 2)


if __name__ == '__main__':
    unittest.main()
