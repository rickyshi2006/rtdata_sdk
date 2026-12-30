from pathlib import Path
import re
import subprocess
import sys
import tempfile
import textwrap
import unittest


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")


class ReleaseWorkflowTest(unittest.TestCase):
    def extract_notes(self, source, tag="v0.4.6"):
        step = WORKFLOW.split("- name: Prepare version-specific release notes\n", 1)[1]
        program = textwrap.dedent(step.split("<<'PY'\n", 1)[1].split("\n          PY", 1)[0])
        with tempfile.TemporaryDirectory() as directory:
            source_path = Path(directory) / "source.md"
            output_path = Path(directory) / "notes.md"
            source_path.write_text(source, encoding="utf-8")
            result = subprocess.run(
                [sys.executable, "-c", program, str(source_path), tag, str(output_path)],
                capture_output=True, text=True, timeout=10)
            output = output_path.read_text(encoding="utf-8") if output_path.exists() else None
        return result, output

    def test_release_notes_select_only_requested_version(self):
        source = ("# 发布说明\n\n## v0.4.7\n\n- 新版本。\n\n"
                  "## v0.4.6\n\n- 本版修复。\n\n### 升级说明\n\n请升级。\n\n"
                  "## v0.4.5\n\n- 旧版本。\n")
        result, output = self.extract_notes(source)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output, "## v0.4.6\n\n- 本版修复。\n\n### 升级说明\n\n请升级。\n")
        self.assertIn('--notes-file "${RUNNER_TEMP}/release-notes.md"', WORKFLOW)
        self.assertNotIn("--notes-file docs/RELEASE-NOTES.md", WORKFLOW)

    def test_release_notes_reject_missing_duplicate_and_empty_sections(self):
        for source in ("## v0.4.5\n\n- 旧版本。\n",
                       "## v0.4.6\n\n- 本版。\n\n## v0.4.6\n\n- 重复。\n",
                       "## v0.4.6\n\n## v0.4.5\n\n- 旧版本。\n",
                       "## v0.4.6\n\n"):
            with self.subTest(source=source):
                result, output = self.extract_notes(source)
                self.assertNotEqual(result.returncode, 0)
                self.assertIsNone(output)

    def test_release_notes_handle_current_file_and_last_section(self):
        source = (ROOT / "docs/RELEASE-NOTES.md").read_text(encoding="utf-8")
        tag = source.splitlines()[0].removeprefix("## ")
        result, output = self.extract_notes(source, tag)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output, source)
        result, output = self.extract_notes("## v0.0.1\n\n- 旧版。\n\n" + source, tag)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(output, source)

    def test_only_version_tags_trigger_publication(self):
        self.assertIn('tags:\n      - "v*"', WORKFLOW)
        self.assertNotIn("workflow_dispatch", WORKFLOW)
        self.assertIn("cancel-in-progress: false", WORKFLOW)

    def test_packages_are_built_once_before_publication(self):
        self.assertEqual(WORKFLOW.count("python -m build\n"), 1)
        self.assertIn("needs: [build, github-release]", WORKFLOW)
        self.assertEqual(WORKFLOW.count("name: sdk-release-dist"), 3)
        self.assertIn("python -m unittest discover -s tests -v", WORKFLOW)
        self.assertIn("Verify wheel in a clean environment", WORKFLOW)

    def test_github_release_never_replaces_existing_assets(self):
        self.assertIn('gh release create "${RELEASE_TAG}"', WORKFLOW)
        self.assertIn("--verify-tag", WORKFLOW)
        self.assertNotIn("--clobber", WORKFLOW)
        self.assertNotIn("action-gh-release", WORKFLOW)

    def test_pypi_job_is_oidc_only_and_does_not_execute_source(self):
        publish = WORKFLOW.split("\n  pypi:\n", 1)[1]
        self.assertIn("name: pypi", publish)
        self.assertIn("permissions:\n      id-token: write", publish)
        self.assertNotIn("checkout@", publish)
        self.assertNotIn("python -m build", publish)
        self.assertNotIn("secrets.", publish)
        self.assertNotIn("password:", publish)
        self.assertNotIn("skip-existing:", publish)
        self.assertIn("sha256sum -c SHA256SUMS", publish)
        self.assertIn("cp dist/*.whl dist/*.tar.gz pypi-dist/", publish)
        self.assertIn("packages-dir: pypi-dist/", publish)

    def test_external_actions_are_pinned(self):
        actions = re.findall(r"^\s*-?\s*uses: (\S+)", WORKFLOW, re.M)
        self.assertTrue(actions)
        for action in actions:
            with self.subTest(action=action):
                self.assertRegex(action, r"^[^@]+@[a-f0-9]{40}$")

    def test_documented_publisher_matches_workflow(self):
        guide = (ROOT / "docs/TRUSTED-PUBLISHING.md").read_text(encoding="utf-8")
        for value in ("rickyshi2006", "rtdata_sdk", "release.yml", "pypi"):
            self.assertIn(f"`{value}`", guide)
        self.assertIn("github.repository == 'rickyshi2006/rtdata_sdk'", WORKFLOW)


if __name__ == "__main__":
    unittest.main()
