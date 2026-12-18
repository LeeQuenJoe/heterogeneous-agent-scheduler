import base64
import json
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from unittest.mock import patch

from agent_scheduler.measurement.preflight import (
    configuration_key,
    evaluate,
    fetch_endpoint,
    make_spec,
    normalize_url,
    require_ready,
    run,
)


def observations(model="model-a", boot="boot-a", gpu="GPU-a", healthy=True):
    body = json.dumps({"data": [{"id": model}]}).encode()
    return {
        "host": {"identity": {"boot_id": boot}},
        "gpu": {"gpus": [{"uuid": gpu, "driver_version": "fixture"}]},
        "health": {
            "http_status": 200 if healthy else None,
            "error": None if healthy else "refused",
        },
        "models": {
            "http_status": 200 if healthy else None,
            "error": None if healthy else "refused",
            "body_base64": base64.b64encode(body).decode() if healthy else None,
        },
    }


class PreflightTests(unittest.TestCase):
    def setUp(self):
        self.spec = make_spec("http://127.0.0.1:8000", "boot-a", "GPU-a", "model-a")

    def test_matching_bindings_do_not_claim_instance_identity(self):
        report = evaluate(self.spec, observations())
        self.assertTrue(report["binding_matches"])
        self.assertTrue(report["service_healthy"])
        self.assertEqual(report["issues"], ["instance_identity_unverified"])
        self.assertEqual(report["status"], "not_ready")
        self.assertFalse(report["execution_ready"])
        self.assertIsNone(report["instance_id"])
        self.assertIsNone(report["deployment_key"])
        with self.assertRaises(RuntimeError):
            require_ready(report)
        with self.assertRaises(RuntimeError):
            require_ready({"status": "ready", "execution_ready": True})

    def test_missing_service_preserves_unknown(self):
        report = evaluate(self.spec, observations(healthy=False))
        self.assertIsNone(report["bindings"]["model_matches"])
        self.assertIsNone(report["observed_model_ids"])
        self.assertFalse(report["binding_matches"])
        self.assertIn("service_unhealthy_or_unavailable", report["issues"])

    def test_individual_binding_mismatches(self):
        for field in ("boot", "gpu", "model"):
            report = evaluate(self.spec, observations(**{field: "wrong"}))
            self.assertFalse(report["bindings"][field + "_matches"])
            self.assertIn(field + "_mismatch", report["issues"])
            self.assertFalse(report["execution_ready"])

    def test_config_fingerprint_is_canonical_and_sensitive(self):
        one = make_spec("http://127.0.0.1:8000", "b", "g", "m", {"x": 1, "y": 2})
        two = make_spec("http://127.0.0.1:8000", "b", "g", "m", {"y": 2, "x": 1})
        self.assertEqual(configuration_key(one), configuration_key(two))
        two["engine_config_declared"]["x"] = 3
        self.assertNotEqual(configuration_key(one), configuration_key(two))
        for value in ([], {"x": float("nan")}):
            with self.assertRaises(ValueError):
                make_spec("http://127.0.0.1:8000", "b", "g", "m", value)

    def test_endpoint_restrictions(self):
        for value in (
            "http://example.com",
            "http://localhost",
            "http://127.0.0.1/a",
            "https://127.0.0.1",
            "http://u:p@127.0.0.1",
            "http://127.0.0.1?x=1",
            "http://127.0.0.1:0",
            "http://127.0.0.1:99999",
        ):
            with self.assertRaises(ValueError):
                normalize_url(value)
        self.assertEqual(normalize_url("http://[::1]:8000/"), "http://[::1]:8000")

    def test_public_entrypoints_reject_nonlocal_spec(self):
        from agent_scheduler.measurement.preflight import observe

        bad = dict(self.spec, base_url="http://example.com")
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "out"
            with self.assertRaises(ValueError):
                run(path, bad)
            self.assertFalse(path.exists())
        with self.assertRaises(ValueError):
            observe(bad, timeout=1, max_bytes=100)
        with self.assertRaises(ValueError):
            fetch_endpoint("http://example.com/health", timeout=1, max_bytes=100)

    def test_saved_evidence_and_exclusive_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "preflight"
            with patch(
                "agent_scheduler.measurement.preflight.observe", return_value=observations()
            ):
                result = run(output, self.spec)
            self.assertEqual(json.loads((output / "preflight.json").read_text()), result)
            self.assertTrue((output / "observations.json").exists())
            self.assertEqual(
                json.loads((output / "requested-deployment.json").read_text()), self.spec
            )
            with self.assertRaises(FileExistsError):
                run(output, self.spec)


class HTTPTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                if self.path == "/slow":
                    time.sleep(0.5)
                if self.path == "/redirect":
                    self.send_response(302)
                    self.send_header("Location", "/forbidden")
                    self.end_headers()
                    return
                payload = b"x" * 200 if self.path == "/big" else b'{"data":[{"id":"model-a"}]}'
                self.send_response(200)
                self.send_header("Content-Length", str(len(payload)))
                self.end_headers()
                try:
                    self.wfile.write(payload)
                except BrokenPipeError:
                    pass

        cls.server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base = f"http://127.0.0.1:{cls.server.server_port}"

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def test_health_models_bounded_response_and_no_redirect(self):
        models = fetch_endpoint(self.base + "/v1/models", timeout=2, max_bytes=100)
        self.assertIsNone(models["error"])
        self.assertEqual(
            json.loads(base64.b64decode(models["body_base64"]))["data"][0]["id"], "model-a"
        )
        self.assertEqual(
            fetch_endpoint(self.base + "/big", timeout=2, max_bytes=100)["error"],
            "response_too_large",
        )
        redirect = fetch_endpoint(self.base + "/redirect", timeout=2, max_bytes=100)
        self.assertEqual(redirect["http_status"], 302)
        self.assertEqual(redirect["error"], "http_error")

    def test_total_timeout(self):
        start = time.monotonic()
        result = fetch_endpoint(self.base + "/slow", timeout=0.15, max_bytes=100)
        self.assertIsNotNone(result["error"])
        self.assertLess(time.monotonic() - start, 1.5)

    def test_closed_port(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), BaseHTTPRequestHandler)
        port = server.server_port
        server.server_close()
        result = fetch_endpoint(f"http://127.0.0.1:{port}/health", timeout=2, max_bytes=100)
        self.assertIsNone(result["http_status"])
        self.assertIsNotNone(result["error"])


if __name__ == "__main__":
    unittest.main()
