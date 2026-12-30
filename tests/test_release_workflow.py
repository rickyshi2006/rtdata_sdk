from pathlib import Path
import re
import unittest


ROOT = Path(__file__).resolve().parents[1]
WORKFLOW = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")


class ReleaseWorkflowTest(unittest.TestCase):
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
