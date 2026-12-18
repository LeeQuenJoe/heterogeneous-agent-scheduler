import socket
import sys
import unittest

from agent_scheduler.measurement.owned_gpu_smoke import check_port_available


@unittest.skipUnless(sys.platform == "linux", "Linux listener lifecycle")
class PortReuseTests(unittest.TestCase):
    def test_time_wait_allowed_active_listener_rejected(self):
        with socket.socket() as listener:
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
            listener.listen()
            with self.assertRaises(OSError):
                check_port_available(port)
            with socket.create_connection(("127.0.0.1", port)) as client:
                connection, _ = listener.accept()
                with connection:
                    connection.shutdown(socket.SHUT_WR)
                    self.assertEqual(client.recv(1), b"")
                    client.shutdown(socket.SHUT_WR)
                    self.assertEqual(connection.recv(1), b"")
        with socket.socket() as plain, self.assertRaises(OSError):
            plain.bind(("127.0.0.1", port))
        check_port_available(port)
