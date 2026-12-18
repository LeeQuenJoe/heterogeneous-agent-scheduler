import asyncio
import tempfile
import unittest
from pathlib import Path
from urllib.parse import urlsplit

from agent_scheduler.measurement.owned_gpu_metrics import engine_metrics
from agent_scheduler.measurement.owned_gpu_trace import TraceReceiver


class EngineGaugeTests(unittest.TestCase):
    def test_duplicate_absent_and_invalid_series_are_null(self):
        raw = (
            'vllm:num_requests_running{engine="0"} 1\n'
            'vllm:num_requests_running{engine="1"} 0\n'
            'vllm:kv_cache_usage_perc{engine="0"} NaN\n'
        )
        self.assertTrue(all(value is None for value in engine_metrics(raw).values()))

    def test_single_engine_values(self):
        raw = (
            'vllm:num_requests_running{engine="0"} 0.0\n'
            'vllm:num_requests_waiting{engine="0"} 1\n'
            'vllm:kv_cache_usage_perc{engine="0"} 0.625\n'
        )
        self.assertEqual(engine_metrics(raw), dict(running=0, waiting=1, kv_usage_fraction=0.625))


class TraceReceiverTests(unittest.IsolatedAsyncioTestCase):
    async def test_private_endpoint_and_empty_protobuf_reply(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            receiver = TraceReceiver(root)
            url = urlsplit(await receiver.start())
            try:
                for path in ("/wrong", url.path):
                    reader, writer = await asyncio.open_connection("127.0.0.1", url.port)
                    writer.write(f"POST {path} HTTP/1.1\r\nContent-Length: 3\r\n\r\nabc".encode())
                    await writer.drain()
                    reply = await reader.read()
                    self.assertEqual(b"200 OK" in reply, path == url.path)
                    writer.close()
                    await writer.wait_closed()
                self.assertEqual([p.read_bytes() for p in root.glob("*.pb")], [b"abc"])
            finally:
                receiver.server.close()
                await receiver.server.wait_closed()
