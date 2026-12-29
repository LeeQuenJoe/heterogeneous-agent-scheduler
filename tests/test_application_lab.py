"""Document application extension and SSH lab boundary. No model needed."""

import http.client
import json
import tempfile
import threading
import unittest
from contextlib import closing
from importlib.util import find_spec
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from agent_scheduler.lab import Handler, Lab, Server, validate
from agent_scheduler.measurement.cpu_tools import parse_document
from agent_scheduler.workflow.apps import APPS, DEFAULT, catalog, resolve
from agent_scheduler.workflow.document import ROOT

DATA = dict(app="review-v1", docs=[0], cpu=1, gpu=2, engine=2, order="fifo")


class ApplicationTests(unittest.IsolatedAsyncioTestCase):
    def test_version_and_legacy(self):
        legacy = {"tasks": [{"template": "document_analysis"}]}
        self.assertIs(resolve(legacy), APPS[DEFAULT])
        for k in ("review-v1", "future", False):
            with self.assertRaises(ValueError):
                resolve(dict(legacy, application=k))
        with self.assertRaises(ValueError):
            catalog(APPS[DEFAULT], APPS[DEFAULT])

    @unittest.skipUnless(find_spec("langgraph"), "workflow extra")
    async def test_both_graphs_match_declared_plan(self):
        class Recorder:
            def __init__(self):
                self.requests = {}

            def expand(self, nodes):
                self.nodes = nodes

            async def submit(self, r):
                if r.node == ROOT:
                    return SimpleNamespace(value=json.dumps(parse_document(r.content)))
                self.requests[r.node] = r
                return SimpleNamespace(value="ok-" + r.node.name)

        for app in APPS.values():
            scheduler = Recorder()
            state = await app.run("真实文本，要求全部确认后释放。" * 80, scheduler)
            chunks = state["chunks"]
            self.assertGreater(len(chunks), 1)
            self.assertEqual(scheduler.nodes, app.plan(len(chunks)))
            outputs = []
            for n in scheduler.nodes:
                req = scheduler.requests[n]
                self.assertEqual(req, app.expected(chunks, outputs))
                outputs.append("ok-" + n.name)
            self.assertEqual(state["report"], outputs[-1])
            self.assertEqual(len(state["summaries"]), len(outputs) - 1)
            if app.key == "review-v1":
                self.assertEqual(len(outputs), 1)
                self.assertIn("".join(chunks), req.content)
                self.assertEqual(req.node.parents, ("parse",))


class LabTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.lab = Lab(Path(temp.name), dict(host="lab.example.org", documents=[__file__]))

    def test_only_reviewed_params(self):
        validate(DATA, 1)
        for patch_ in (
            dict(cpu=True),
            dict(cpu=0),
            dict(engine=3),
            dict(gpu=1.0),
            dict(app="../"),
            dict(order="shell"),
            dict(docs=[]),
            dict(docs=[0, 0]),
            dict(docs=["../private"]),
            dict(docs=[-1]),
            dict(docs=[1]),
            dict(port=23),
            dict(app=[]),
        ):
            with self.assertRaises(ValueError):
                validate({**DATA, **patch_}, 1)

    def test_api(self):
        with Server(("127.0.0.1", 0), Handler) as server:
            server.lab = self.lab
            thread = threading.Thread(target=server.serve_forever)
            thread.start()
            try:

                def status(**extra):
                    h = {
                        "Host": self.lab.host,
                        "Authorization": "Bearer " + self.lab.token,
                        "Origin": "https://" + self.lab.host,
                        "Content-Type": "application/json",
                        **extra,
                    }
                    with closing(
                        http.client.HTTPConnection(*server.server_address, timeout=3)
                    ) as conn:
                        conn.request("POST", "/api/run", json.dumps(DATA), h)
                        return conn.getresponse().status

                self.assertEqual(status(Host="other"), 403)
                self.assertEqual(status(Authorization="wrong"), 401)
                self.assertEqual(status(Origin="https://other"), 403)
                self.assertEqual(status(**{"Content-Type": "text/plain"}), 403)
                with patch.object(self.lab, "execute"):
                    self.assertEqual(status(), 202)
                    self.assertEqual(status(), 409)
                    key = self.lab.active
                    with self.assertRaises(RuntimeError):
                        self.lab.stop("old")
                    self.lab.stop(key)
                    self.assertTrue((self.lab.home / key / "STOP").is_file())
                    with self.assertRaises(RuntimeError):
                        self.lab.result(key)
                    with self.assertRaises(ValueError):
                        self.lab.result("../../config")
            finally:
                server.shutdown()
                thread.join()
