"""Настоящий сервер (server.py / "server (2).py", участник №1)."""
import json
import os
import tempfile
import unittest

from tests.helpers import (find_script, read_json_line, run_client,
                           server_script, start_process, stop_process,
                           wait_for_path)

LINUX_ONLY = unittest.skipUnless(hasattr(os, "mkfifo"), "нужны FIFO (Linux)")


@LINUX_ONLY
class RealServerAlone(unittest.TestCase):
    """Проверяем сервер по его собственному описанию протокола."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.dir = os.path.realpath(self.tmp.name)
        self.proc = start_process(
            server_script(), ["--id", "srv1", "--dir", self.dir, "--timeout", "60"])
        self.server_fifo = os.path.join(self.dir, "server_srv1.fifo")
        self.assertTrue(wait_for_path(self.server_fifo), "FIFO сервера не создан")
        self.reply_path = os.path.join(self.dir, "client_c1.fifo")
        os.mkfifo(self.reply_path)
        self.reply_fd = os.open(self.reply_path, os.O_RDONLY | os.O_NONBLOCK)

    def tearDown(self):
        os.close(self.reply_fd)
        stop_process(self.proc)
        self.tmp.cleanup()

    def ask(self, command):
        request = {"client_id": "c1", "reply_fifo": self.reply_path,
                   "command": command}
        fd = os.open(self.server_fifo, os.O_WRONLY | os.O_NONBLOCK)
        try:
            os.write(fd, (json.dumps(request) + "\n").encode("utf-8"))
        finally:
            os.close(fd)
        return read_json_line(self.reply_fd)

    def test_ping_gets_pong(self):
        reply = self.ask("PING")
        self.assertIsNotNone(reply, "сервер не ответил за 5 секунд")
        self.assertEqual(reply["command"], "PONG")
        self.assertEqual(reply["server_id"], "srv1")
        self.assertEqual(reply["client_id"], "c1")

    def test_unknown_command_gets_error(self):
        reply = self.ask("hello")
        self.assertIsNotNone(reply)
        self.assertEqual(reply["command"], "ERROR")

    def test_garbage_does_not_kill_server(self):
        fd = os.open(self.server_fifo, os.O_WRONLY | os.O_NONBLOCK)
        os.write(fd, b"\xff\xfe garbage\n{not json}\n[1,2]\n")
        os.close(fd)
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
            second.wait(timeout=5)   # должен сам завершиться с ошибкой
        except Exception:
            pass
        code = second.poll()
        out = stop_process(second)
        self.assertEqual(code, 1, "второй сервер с тем же ID не должен запускаться")
        self.assertIn("уже работает", out)


@LINUX_ONLY
class ClientWithRealServer(unittest.TestCase):
    @unittest.expectedFailure
    def test_client_py_can_ping_real_server(self):
        """БАГ ИНТЕГРАЦИИ (участники №1 и №2): client.py и server.py говорят
        на разных протоколах:
          * клиент шлёт {"type":"PING","from":...,"req":...}, а сервер ждёт
            {"client_id":...,"reply_fifo":...,"command":"PING"};
          * клиент ищет серверы в /tmp/pingpong, а сервер по умолчанию
            лежит в /tmp/fifo_ipc;
          * клиент ждёт PONG с полем status, сервер отвечает по-другому.
        Когда договорятся об общем формате - уберите expectedFailure."""
        tmp = tempfile.TemporaryDirectory()
        proc = start_process(
            server_script(), ["--id", "srv1", "--dir", tmp.name, "--timeout", "60"])
        try:
            self.assertTrue(wait_for_path(os.path.join(tmp.name, "server_srv1.fifo")))
            out = run_client(find_script("client.py"), "A1",
                             ["ping", "exit"], tmp.name, timeout=40)
            self.assertIn("PONG from", out)
        finally:
            stop_process(proc)
            tmp.cleanup()


if __name__ == "__main__":
    unittest.main()
