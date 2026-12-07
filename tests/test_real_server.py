import json
import os
import tempfile
import unittest

from tests.helpers import (read_json_line, server_script, start_process,
                           stop_process, wait_for_path)
from tests.scenarios import ClientScenarios

LINUX_ONLY = unittest.skipUnless(hasattr(os, "mkfifo"), "FIFO need Linux")


@LINUX_ONLY
class RealServerWithClient(ClientScenarios, unittest.TestCase):
    test_client_without_server_reports_not_found = None

    def start_server(self, server_id, capacity=100, idle=60):
        proc = start_process(server_script(), [
            "--id", server_id, "--dir", self.bus,
            "--timeout", str(idle), "--capacity", str(capacity)])
        self.servers.append(proc)
        fifo = os.path.join(self.bus, f"server_{server_id}.fifo")
        self.assertTrue(wait_for_path(fifo))
        return proc


@LINUX_ONLY
class RealServerOldFormat(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = os.path.realpath(self.tmp.name)
        self.proc = start_process(
            server_script(), ["--id", "srv1", "--dir", self.dir, "--timeout", "60"])
        self.server_fifo = os.path.join(self.dir, "server_srv1.fifo")
        self.assertTrue(wait_for_path(self.server_fifo))
        self.reply_path = os.path.join(self.dir, "client_c1.fifo")
        os.mkfifo(self.reply_path)
        self.reply_fd = os.open(self.reply_path, os.O_RDONLY | os.O_NONBLOCK)

    def tearDown(self):
        os.close(self.reply_fd)
        stop_process(self.proc)
        self.tmp.cleanup()

    def write(self, data):
        fd = os.open(self.server_fifo, os.O_WRONLY | os.O_NONBLOCK)
        try:
            os.write(fd, data)
        finally:
            os.close(fd)

    def ask(self, command):
        request = {"client_id": "c1", "reply_fifo": self.reply_path,
                   "command": command}
        self.write((json.dumps(request) + "\n").encode("utf-8"))
        return read_json_line(self.reply_fd)

    def test_ping_gets_pong(self):
        reply = self.ask("PING")
        self.assertEqual(reply["command"], "PONG")
        self.assertEqual(reply["server_id"], "srv1")

    def test_unknown_command_gets_error(self):
        self.assertEqual(self.ask("hello")["command"], "ERROR")

    def test_garbage_does_not_kill_server(self):
        self.write(b"\xff\xfe garbage\n{not json}\n[1,2]\n")
        self.assertEqual(self.ask("ping")["command"], "PONG")
        self.assertIsNone(self.proc.poll())

    def test_discovery_file_is_created(self):
        info = os.path.join(self.dir, "server_srv1.json")
        self.assertTrue(wait_for_path(info))
        with open(info, encoding="utf-8") as f:
            self.assertEqual(json.load(f)["server_id"], "srv1")

    def test_second_server_with_same_id_is_refused(self):
        second = start_process(
            server_script(), ["--id", "srv1", "--dir", self.dir])
        try:
            second.wait(timeout=5)
        except Exception:
            pass
        code = second.poll()
        out = stop_process(second)
        self.assertEqual(code, 1)
        self.assertIn("уже работает", out)


@LINUX_ONLY
class RealServerIdleQuestion(unittest.TestCase):
    def run_idle(self, answer):
        tmp = tempfile.TemporaryDirectory()
        proc = start_process(
            server_script(), ["--id", "idle1", "--dir", tmp.name, "--timeout", "1"])
        try:
            if answer is None:
                proc.stdin.close()
            else:
                proc.stdin.write(answer + "\n")
                proc.stdin.flush()
            proc.wait(timeout=8)
            code = proc.returncode
        finally:
            out = stop_process(proc)
            tmp.cleanup()
        return code, out

    def test_answer_no_stops_server(self):
        code, out = self.run_idle("нет")
        self.assertEqual(code, 0)
        self.assertIn("Продолжаем работу?", out)

    def test_closed_input_stops_server(self):
        code, out = self.run_idle(None)
        self.assertEqual(code, 0)

    def test_answer_yes_keeps_server_running(self):
        tmp = tempfile.TemporaryDirectory()
        proc = start_process(
            server_script(), ["--id", "idle2", "--dir", tmp.name, "--timeout", "1"])
        try:
            proc.stdin.write("да\n")
            proc.stdin.flush()
            import time
            time.sleep(3)
            self.assertIsNone(proc.poll())
        finally:
            stop_process(proc)
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
