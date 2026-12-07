"""Клиент (client.py) + заглушка сервера (stub_server.py): сценарии с сдачи."""
import os
import tempfile
import unittest

from tests import helpers
from tests.helpers import (find_script, run_client, start_process,
                           stop_process, wait_for_path)

LINUX_ONLY = unittest.skipUnless(hasattr(os, "mkfifo"), "нужны FIFO (Linux)")


@LINUX_ONLY
class ClientWithStubServer(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.bus = self.tmp.name
        self.client = find_script("client.py")
        self.stub = find_script("stub_server.py")
        self.servers = []

    def tearDown(self):
        for proc in self.servers:
            stop_process(proc)
        self.tmp.cleanup()

    def start_server(self, server_id, capacity=100, idle=60):
        proc = start_process(self.stub, [server_id, str(capacity), str(idle)],
                             env={"PINGPONG_DIR": self.bus})
        self.servers.append(proc)
        fifo = os.path.join(self.bus, f"server_{server_id}.fifo")
        self.assertTrue(wait_for_path(fifo), f"сервер {server_id} не создал FIFO")
        return proc

    def test_ping_gets_pong(self):
        self.start_server("S1")
        out = run_client(self.client, "A1", ["ping", "exit"], self.bus)
        self.assertIn("PONG from S1: ok", out)

    def test_two_clients_one_after_another(self):
        self.start_server("S1")
        out1 = run_client(self.client, "A1", ["ping", "exit"], self.bus)
        out2 = run_client(self.client, "A2", ["ping", "exit"], self.bus)
        self.assertIn("Client A1", out1)
        self.assertIn("Client A2", out2)
        self.assertIn("PONG from S1: ok", out1)
        self.assertIn("PONG from S1: ok", out2)

    def test_unknown_command_is_error_on_client(self):
        self.start_server("S1")
        out = run_client(self.client, "A1", ["hello", "exit"], self.bus)
        self.assertIn('Error: "hello" is not a valid command', out)
        self.assertNotIn("PONG", out)

    def test_ping_is_case_insensitive(self):
        self.start_server("S1")
        out = run_client(self.client, "A1", ["PING", "exit"], self.bus)
        self.assertIn("PONG from S1: ok", out)

    def test_client_chooses_one_of_three_servers(self):
        for sid in ("S1", "S2", "S3"):
            self.start_server(sid)
        out = run_client(self.client, "A1", ["ping", "S2", "exit"], self.bus)
        self.assertIn("Servers found: 3", out)
        self.assertIn("PONG from S2: ok", out)

    def test_invalid_client_id_is_rejected(self):
        out = run_client(self.client, "bad id!", ["exit"], self.bus)
        self.assertIn("Error: id may contain only", out)

    def test_client_without_server_reports_not_found(self):
        """Клиент без сервера: ждёт TIMEOUT (10 с) и пишет 'server not found'.
        Тест занимает ~10 секунд, потому что тайм-аут зашит в client.py."""
        out = run_client(self.client, "A1", ["ping"], self.bus, timeout=40)
        self.assertIn("server not found", out)

    def test_server_survives_client_that_vanished(self):
        proc = self.start_server("S1")
        run_client(self.client, "A1", ["ping"], self.bus)  # выход без 'exit'
        self.assertIsNone(proc.poll(), "сервер упал после ухода клиента")
        out = run_client(self.client, "A2", ["ping", "exit"], self.bus)
        self.assertIn("PONG from S1: ok", out)

    def test_busy_server_is_reported(self):
        self.start_server("S1", capacity=0)
        out = run_client(self.client, "A1", ["ping"], self.bus)
        self.assertIn("busy", out)


if __name__ == "__main__":
    unittest.main()
