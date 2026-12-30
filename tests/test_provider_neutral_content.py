from pathlib import Path
import hashlib
import re
import subprocess
import unittest


ROOT = Path(__file__).resolve().parents[1]
# One-way signatures avoid including the rejected names in the public guard.
BLOCKED = frozenset((
    'cf83f0f9828551b6247bfc9288d0740dd5b3ccb8501f8caed37c19b912ae4438',
    '9b58e68145a79ca0e19957f3e5c88fd92ff2e28a7bd09ed30ee365fc4f9aafe0',
    'a3d1a4ced32f81b2aaf3342a821c10b7652c4e13c3d949e5441c3e82503c16c9',
    '8734e05d5f5ddf54bdc3c2856d3e669e39a5424c27e0499d801a7efe9994ed68',
    'f10309cdd0da08cf7445b7a08b5ef77b2081e5441918dede15fcd7c74ffddb8e',
    'ba646f31ba4d3809da4abd8194b6232032acf850b1fced12728ec4669812d139',
    '9306bf8cec731c9a752d3cee3ba8fa6b7a12d63974574f224b9fa0e9cbdff94c',
    '19eda5e2da7b42529bf4482310f14c47103d54a4cc043e23c6e352b25309a113',
    '0fb9765e58d296e5762b8a9d884224cf812f739f2815b12625bfc9c309486a4e',
    '64469c596b2d8211edd9bb38edcb8447dc66839db69de1aa2c7cefb41a86e7fa',
    'd5d4f1e5cc5a6d94cba168f97a4e0753a5a2123955180ff743ae71f2464c8a89',
    'bb880b5de83195f76650615b5331a9ae2c94f7f8e1dc0d05e2f6ee48292030ad',
    '076eb97e10eefb6e7469959a278dd3f1979cdae0e3da9c982cf2c89e49d946fa',
    '6a5a52d1aedec3058ce5115d7d8f932f9ab90c56b157646db83a19cd92a79dc4',
    '39d9c7f38c533a3344a43e91e40d477a1dbbc12148013c9eb5af6a34583ba998',
    '9b632338ff20141957ecec34fb6bdf22d7482c0967d6b73db2a147575b2bcb48',
    '99da41b4a60e34d30b0c669d548eed89058dcd7728c54967cb0b9c5a7bb46b95',
    '0e35923eb327f4646f477333f1e670e3d30ceb16fff1874ac7a0339fcbe5ae2b',
    'b02b87488b0c202199828b280806d2ecc2ee4e3e7a79ebbfe5e06203d7ecba7e',
))


def contains_blocked_name(text, signatures=BLOCKED):
    words = set(re.findall(r'(?<![a-z0-9])[a-z][a-z0-9]*(?![a-z0-9])', text.casefold()))
    for run in re.findall(r'[\u4e00-\u9fff]+', text):
        for size in range(2, 7):
            words.update(run[i:i + size] for i in range(len(run) - size + 1))
    return any(hashlib.sha256(word.encode('utf-8')).hexdigest() in signatures for word in words)


class ProviderNeutralContentTest(unittest.TestCase):
    def test_blocked_signatures_match_names_not_standard_identifiers(self):
        signatures = {hashlib.sha256(value.encode()).hexdigest()
                      for value in ('examplevendor', '示例厂商')}
        for candidate in ('ExampleVendor', 'EXAMPLEVENDOR-symbol-map-v1',
                          'source_examplevendor_table', '数据源示例厂商说明'):
            self.assertTrue(contains_blocked_name(candidate, signatures))
        for value in ('Windows', 'windows-2022', 'window_size', 'FEATURE_WINDOW_UPDATE',
                      'future', 'futures', 'concurrent.futures', 'overseas_futures'):
            self.assertFalse(contains_blocked_name(value), value)

    def test_tracked_public_files_are_provider_neutral(self):
        result = subprocess.run(['git', 'ls-files', '-z'],
                                cwd=ROOT, capture_output=True, timeout=10)
        if result.returncode:
            self.skipTest('公开内容检查需在 Git 源码仓库运行')
        names = [name.decode('utf-8') for name in result.stdout.split(b'\0') if name]
        self.assertTrue(names, '公开内容检查需在源码仓库运行')
        for name in names:
            path = ROOT / name
            with self.subTest(path=name):
                self.assertFalse(contains_blocked_name(name), '公开文件名包含受限名称')
                data = path.read_bytes()
                self.assertLessEqual(len(data), 4 * 1024 * 1024)
                self.assertFalse(contains_blocked_name(data.decode('utf-8')), '公开内容包含受限名称')


if __name__ == '__main__':
    unittest.main()
