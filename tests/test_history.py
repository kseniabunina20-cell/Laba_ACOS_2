"""Тесты history.py (участник №3)."""
import os
import tempfile
import unittest

from tests import helpers  # noqa: F401
import protocol
from history import History, handle_chat_message, handle_get_history


class HistoryTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.path = os.path.join(self.tmp.name, "history.jsonl")
        self.h = History(self.path)

    def tearDown(self):
        self.tmp.cleanup()

    def chat(self, text, sender="alice"):
        return protocol.make_message(protocol.CHAT_MESSAGE, sender, text)

    def test_no_file_means_empty_history(self):
        self.assertEqual(self.h.read_all(), [])

    def test_append_and_read_back_in_order(self):
        for text in ("раз", "два", "три"):
            self.h.append(self.chat(text))
        self.assertEqual([m["payload"] for m in self.h.read_all()],
                         ["раз", "два", "три"])

    def test_limit_returns_last_messages(self):
        for i in range(5):
            self.h.append(self.chat(f"msg{i}"))
        self.assertEqual([m["payload"] for m in self.h.read_all(limit=2)],
                         ["msg3", "msg4"])

    def test_timestamps_are_saved(self):
        self.h.append(self.chat("hello"))
        self.assertIn("timestamp", self.h.read_all()[0])

    def test_append_rejects_invalid_message(self):
        with self.assertRaises(protocol.ProtocolError):
            self.h.append({"type": "CHAT_MESSAGE"})
        self.assertEqual(self.h.read_all(), [])

    def test_broken_lines_are_skipped_and_counted(self):
        self.h.append(self.chat("до"))
        with open(self.path, "a", encoding="utf-8") as f:
            f.write("это мусор\n{\"type\": \"PING\"}\n")
        self.h.append(self.chat("после"))
        msgs = self.h.read_all()
        self.assertEqual([m["payload"] for m in msgs], ["до", "после"])
        self.assertEqual(self.h.skipped, 2)

    def test_binary_garbage_file_is_quarantined(self):
        with open(self.path, "wb") as f:
            f.write(b"\xff\xfe\x00\x81\x82\n")
        self.assertEqual(self.h.read_all(), [])
        self.assertTrue(os.path.exists(self.path + ".corrupt"))
        self.assertFalse(os.path.exists(self.path))
        # после карантина историей снова можно пользоваться
        self.h.append(self.chat("новая жизнь"))
        self.assertEqual(len(self.h.read_all()), 1)


class CommandHandlers(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.h = History(os.path.join(self.tmp.name, "h.jsonl"))

    def tearDown(self):
        self.tmp.cleanup()

    def test_chat_message_is_saved_and_acknowledged(self):
        msg = protocol.make_message(protocol.CHAT_MESSAGE, "bob", "привет")
        reply = handle_chat_message(self.h, msg)
        self.assertEqual(reply["type"], protocol.CHAT_MESSAGE)
        self.assertEqual(len(self.h.read_all()), 1)

    def test_get_history_returns_history_message(self):
        for text in ("a", "b", "c"):
            handle_chat_message(
                self.h, protocol.make_message(protocol.CHAT_MESSAGE, "bob", text))
        req = protocol.make_message(protocol.GET_HISTORY, "bob", "2")
        reply = handle_get_history(self.h, req)
        self.assertEqual(reply["type"], protocol.HISTORY)
        self.assertEqual([m["payload"] for m in reply["payload"]], ["b", "c"])

    def test_get_history_with_bad_limit_returns_everything(self):
        handle_chat_message(
            self.h, protocol.make_message(protocol.CHAT_MESSAGE, "bob", "a"))
        req = protocol.make_message(protocol.GET_HISTORY, "bob", "не число")
        self.assertEqual(len(handle_get_history(self.h, req)["payload"]), 1)


if __name__ == "__main__":
    unittest.main()
