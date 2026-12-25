import importlib.util
from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parents[1]


def load(rel: str):
    path = ROOT / rel
    spec = importlib.util.spec_from_file_location(path.stem.replace("-", "_"), path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


init_staging = load("scripts/init-staging.py")
runner = load("scripts/run-acceptance.py")


class Blake3ReferenceTests(unittest.TestCase):
    # Official BLAKE3 test vectors (from the BLAKE3 specification test_vectors.json)
    def test_empty(self):
        self.assertEqual(
            init_staging.blake3_hex(b""),
            "af1349b9f5f9a1a6a0404dea36dcc9499bcb25c9adc112b7cc9a93cae41f3262",
        )

    def test_short_abc(self):
        self.assertEqual(
            init_staging.blake3_hex(b"abc"),
            "6437b3ac38465133ffb63b75273a8db548c558465d79db03fd359c6cd5bd9d85",
        )

    def test_64_bytes_exact_block(self):
        data = bytes(i % 251 for i in range(64))
        self.assertEqual(
            init_staging.blake3_hex(data),
            "4eed7141ea4a5cd4b788606bd23f46e212af9cacebacdc7d1f4c6dc7f2511b98",
        )

    def test_1024_bytes_single_chunk(self):
        data = bytes(i % 251 for i in range(1024))
        self.assertEqual(
            init_staging.blake3_hex(data),
            "42214739f095a406f3fc83deb889744ac00df831c10daa55189b5d121c855af7",
        )

    def test_2048_bytes_multi_chunk(self):
        data = bytes(i % 251 for i in range(2048))
        self.assertEqual(
            init_staging.blake3_hex(data),
            "e776b6028c7cd22a4d0ba182a8bf62205d2ef576467e838ed6f2529b85fba24a",
        )


class StagingComposeContractTests(unittest.TestCase):
    def test_staging_live_project_is_never_swept_by_acceptance_runner(self):
        projects = runner.compose_file_projects()
        self.assertNotIn(("compose.staging.yml", "whitewater-staging"), projects)
        self.assertIn(("compose.staging.yml", "whitewater-staging-test"), projects)

    def test_staging_script_is_registered_on_mixed_version_lane(self):
        lane = next(l for l in runner.lane_catalog() if l.name == "mixed-version")
        self.assertIn("test-staging-compose.py", lane.scripts)

    def test_release_workflow_publishes_crate_binaries_and_ghcr(self):
        wf = (ROOT / ".github/workflows/release.yml").read_text(encoding="utf-8")
        self.assertIn("packages: write", wf)
        self.assertIn("ghcr.io/osodevops/whitewater", wf)
        self.assertIn("cargo package --allow-dirty", wf)
        self.assertIn("linux-x86_64.tar.gz", wf)


if __name__ == "__main__":
    unittest.main()
