import os
import tempfile
import unittest
from pathlib import Path

from agent_scheduler.measurement.owned_gpu_smoke import deployment_fingerprint, prepare_environment


class CUDAEnvironmentTests(unittest.TestCase):
    def fixture(self, root, version="fixture-v1"):
        (root / "bin").mkdir(parents=True)
        (root / "include").mkdir()
        (root / "lib").mkdir()
        nvcc = root / "bin/nvcc"
        nvcc.write_text(f"#!/bin/sh\nprintf '%s\\n' '{version}'\n")
        nvcc.chmod(0o700)
        return nvcc

    def test_child_only_environment_and_toolchain_receipt(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.fixture(root)
            inherited = {"PATH": "/usr/bin", "CUDA_HOME": "old", "KEEP": "yes"}
            before = dict(os.environ)
            env, toolchain = prepare_environment(inherited, "GPU-fixture", root)
            self.assertEqual(os.environ, before)
            self.assertEqual(inherited, {"PATH": "/usr/bin", "CUDA_HOME": "old", "KEEP": "yes"})
            self.assertEqual(env["CUDA_HOME"], str(root.resolve()))
            self.assertEqual(env["PATH"], str(root / "bin") + os.pathsep + "/usr/bin")
            self.assertEqual(env["KEEP"], "yes")
            self.assertEqual(env["CUDA_VISIBLE_DEVICES"], "GPU-fixture")
            self.assertEqual(toolchain["nvcc_version_stdout"], "fixture-v1\n")
            self.assertEqual(len(toolchain["nvcc_sha256"]), 64)

    def test_venv_ninja_precedes_inherited_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            self.fixture(root)
            bindir = root / "serving-env/bin"
            bindir.mkdir(parents=True)
            ninja = bindir / "ninja"
            ninja.write_text("#!/bin/sh\necho 1.13.0\n")
            ninja.chmod(0o700)
            env, receipt = prepare_environment(
                {"PATH": "/missing"}, "GPU-test", root, bindir / "vllm"
            )
            self.assertEqual(
                env["PATH"].split(os.pathsep), [str(root / "bin"), str(bindir), "/missing"]
            )
            self.assertEqual(receipt["ninja_path"], str(ninja))
            self.assertEqual(receipt["ninja_version"], "1.13.0")

    def test_invalid_toolkits_refused(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            with self.assertRaises(ValueError):
                prepare_environment({}, "GPU-fixture", root)
            nvcc = self.fixture(root)
            nvcc.chmod(0o600)
            with self.assertRaises(ValueError):
                prepare_environment({}, "GPU-fixture", root)
            nvcc.chmod(0o700)
            (root / "lib").rmdir()
            with self.assertRaises(ValueError):
                prepare_environment({}, "GPU-fixture", root)

    def test_fingerprint_changes_with_nvcc_and_path(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            nvcc = self.fixture(root)
            env, first = prepare_environment({}, "GPU-fixture", root)
            first_key = deployment_fingerprint(dict(cuda_toolchain=first, child_environment=env))
            nvcc.write_text("#!/bin/sh\nprintf '%s\\n' 'fixture-v2'\n")
            env, second = prepare_environment({}, "GPU-fixture", root)
            second_key = deployment_fingerprint(dict(cuda_toolchain=second, child_environment=env))
            self.assertNotEqual(first_key, second_key)
            changed = dict(env, CUDA_HOME="other")
            self.assertNotEqual(
                second_key,
                deployment_fingerprint(dict(cuda_toolchain=second, child_environment=changed)),
            )

    def test_deployment_key_ignores_run_specific_values_and_retains_trace_mode(self):
        def fingerprint(alias, port, endpoint=None):
            argv = ["vllm", "serve", "model", "--served-model-name", alias, "--port", port]
            if endpoint:
                argv.extend(["--otlp-traces-endpoint", endpoint])
            return deployment_fingerprint({"argv": argv})

        traced = fingerprint("a", "8000", "http://127.0.0.1:14000/a")
        self.assertEqual(traced, fingerprint("b", "8001", "http://127.0.0.1:15000/b"))
        self.assertNotEqual(traced, fingerprint("b", "8001"))

    def test_omitted_override_preserves_existing_semantics(self):
        source = {"PATH": "/usr/bin", "CUDA_HOME": "inherited"}
        env, evidence = prepare_environment(source, "GPU-fixture", None)
        self.assertIsNone(evidence)
        self.assertEqual(env["CUDA_HOME"], "inherited")
        self.assertEqual(env["PATH"], "/usr/bin")
        self.assertIsNot(env, source)


if __name__ == "__main__":
    unittest.main()
