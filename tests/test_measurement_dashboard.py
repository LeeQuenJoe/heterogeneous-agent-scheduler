import json
import os
import socket
import tempfile
import threading
import time
import unittest
from http.client import HTTPConnection
from pathlib import Path

from agent_scheduler.measurement.dashboard import serve


class DashboardTests(unittest.TestCase):
    def test_read_only_live_dashboard(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        tmp_path = Path(directory.name)
        source = tmp_path / "view.json"
        with serve(source, 0, 3) as server:
            worker = threading.Thread(target=server.serve_forever)
            worker.start()
            try:

                def request(path="/api/state", method="GET", headers=None):
                    connection = HTTPConnection("127.0.0.1", server.server_port, timeout=3)
                    try:
                        connection.request(method, path, headers=headers or {})
                        response = connection.getresponse()
                        return response.status, response.read()
                    finally:
                        connection.close()

                assert json.loads(request()[1])["status"] == "unavailable"
                assert request("/")[0] == 200
                for sequence in (1, 2):
                    snap = dict(schema_version="1.0", sequence=sequence, resources=[], runtime=None)
                    pending = tmp_path / "pending"
                    pending.write_text(json.dumps(snap))
                    pending.replace(source)
                    before = source.stat().st_mtime_ns
                    result = json.loads(request()[1])
                    assert result["status"] == "live"
                    assert result["snapshot"] == snap
                    assert request(method="POST")[0] == 405
                    assert source.stat().st_mtime_ns == before
                    assert json.loads(source.read_text()) == snap
                old = time.time() - 10
                os.utime(source, (old, old))
                assert json.loads(request()[1])["status"] == "stale"
                assert request("/../view.json")[0] == 404
                assert request(headers={"Host": "external.example"})[0] == 403
            finally:
                server.shutdown()
                worker.join()

    def test_control_route_and_origin(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / "snapshot.json"
            source.write_text('{"schema_version":"1.0"}')
            with serve(source, 0, enable_controls=True) as server:
                thread = threading.Thread(target=server.serve_forever)
                thread.start()
                try:
                    host = f"127.0.0.1:{server.server_port}"

                    def call(method, path, body=None, headers=None):
                        conn = HTTPConnection(host, timeout=3)
                        try:
                            conn.request(method, path, body, headers or {})
                            response = conn.getresponse()
                            return response.status, response.read()
                        finally:
                            conn.close()

                    token = json.loads(call("GET", "/api/state")[1])["control_token"]
                    headers = {
                        "Origin": f"http://{host}",
                        "X-Control-Token": token,
                        "Content-Type": "application/json",
                    }
                    data = dict(value=2, run_id="run", expected_version=1, request_id="req")
                    route = "/api/max-inflight"
                    for spoof in (
                        {"Origin": "http://example.org"},
                        {"X-Control-Token": ""},
                        {"Host": "elsewhere"},
                    ):
                        assert call("POST", route, json.dumps(data), headers | spoof)[0] == 403
                    for bad in (
                        {"value": True},
                        {"value": 0},
                        {"expected_version": -1},
                        {"knob": "other"},
                        {"path": "/tmp/other"},
                    ):
                        assert call("POST", route, json.dumps(data | bad), headers)[0] == 400
                    assert call("POST", route, json.dumps(data), headers)[0] == 503
                    with socket.socket(socket.AF_UNIX) as listener:
                        listener.bind(str(source.parent / "control.sock"))
                        listener.listen()
                        for status, http_status in (("effective", 200), ("rejected", 409)):
                            received = []

                            def respond():
                                connection, _ = listener.accept()
                                with connection, connection.makefile("rb") as stream:
                                    received.append(json.loads(stream.readline()))
                                    connection.sendall(
                                        json.dumps(dict(status=status)).encode() + b"\n"
                                    )

                            responder = threading.Thread(target=respond)
                            responder.start()
                            result = call("POST", route, json.dumps(data), headers)
                            responder.join()
                            assert result[0] == http_status
                            assert received == [data | {"knob": "gpu.max_inflight"}]
                finally:
                    server.shutdown()
                    thread.join()
