"""Тесты protocol.py (участник №3)."""
import json
import unittest

from tests import helpers  # noqa: F401  (настраивает sys.path)
import protocol
from protocol import ProtocolError


class MessageBuilders(unittest.TestCase):
    def test_make_message_has_all_fields(self):
        msg = protocol.make_message(protocol.CHAT_MESSAGE, "alice", "привет")
        for field in protocol.REQUIRED_FIELDS:
            self.assertIn(field, msg)

    def test_ping_pong_error_types(self):
        self.assertEqual(protocol.make_ping("c1")["type"], protocol.PING)
        self.assertEqual(protocol.make_pong("s1", "c1")["type"], protocol.PONG)
        self.assertEqual(protocol.make_error("s1", "oops")["type"], protocol.ERROR)

    def test_timestamp_is_iso(self):
        msg = protocol.make_ping("c1")
        from datetime import datetime
        datetime.fromisoformat(msg["timestamp"])  # не должно падать


class Validation(unittest.TestCase):
    def good(self, **over):
        msg = {"type": "PING", "sender_id": "c1", "payload": "",
               "timestamp": "2026-01-01T10:00:00+00:00"}
        msg.update(over)
        return msg

    def test_valid_message_passes(self):
        protocol.validate(self.good())

    def test_not_a_dict(self):
        for bad in ([], "text", 5, None):
            with self.assertRaises(ProtocolError):
                protocol.validate(bad)

    def test_missing_fields(self):
        for field in protocol.REQUIRED_FIELDS:
            msg = self.good()
            del msg[field]
            with self.assertRaises(ProtocolError, msg=field):
                protocol.validate(msg)

    def test_unknown_type(self):
        with self.assertRaises(ProtocolError):
            protocol.validate(self.good(type="WTF"))

    def test_empty_sender(self):
        for bad in ("", 123, None):
            with self.assertRaises(ProtocolError):
                protocol.validate(self.good(sender_id=bad))

    def test_bad_timestamp(self):
        for bad in ("вчера", "2026-99-99", 12345):
            with self.assertRaises(ProtocolError):
                protocol.validate(self.good(timestamp=bad))

    def test_chat_message_needs_text(self):
        for bad in ("", "   ", None, 5):
            with self.assertRaises(ProtocolError):
                protocol.validate(self.good(type="CHAT_MESSAGE", payload=bad))

    def test_history_payload_must_be_list(self):
        with self.assertRaises(ProtocolError):
            protocol.validate(self.good(type="HISTORY", payload="не список"))
        protocol.validate(self.good(type="HISTORY", payload=[]))


class Serialization(unittest.TestCase):
    def test_roundtrip_with_unicode(self):
        msg = protocol.make_message(protocol.CHAT_MESSAGE, "alice", "Привет, мир! 🙂")
        raw = protocol.serialize(msg)
        self.assertIsInstance(raw, bytes)
        self.assertTrue(raw.endswith(b"\n"))
        self.assertEqual(raw.count(b"\n"), 1, "одно сообщение = одна строка")
        self.assertEqual(protocol.deserialize(raw), msg)

    def test_deserialize_accepts_str(self):
        raw = protocol.serialize(protocol.make_ping("c1")).decode("utf-8")
        self.assertEqual(protocol.deserialize(raw)["type"], "PING")

    def test_invalid_json(self):
        with self.assertRaises(ProtocolError):
            protocol.deserialize("{это не json".encode("utf-8"))

    def test_empty_input(self):
        for empty in (b"", b"   \n", ""):
            with self.assertRaises(ProtocolError):
                protocol.deserialize(empty)

    def test_json_but_not_object(self):
        with self.assertRaises(ProtocolError):
            protocol.deserialize(b"[1, 2, 3]")

    def test_bad_utf8(self):
        with self.assertRaises(ProtocolError):
            protocol.deserialize(b"\xff\xfe\xfa")

    def test_too_long(self):
        with self.assertRaises(ProtocolError):
            protocol.deserialize(b"x" * (protocol.MAX_LINE_BYTES + 1))

    def test_serialize_rejects_invalid_message(self):
        with self.assertRaises(ProtocolError):
            protocol.serialize({"type": "PING"})


class KnownBugs(unittest.TestCase):
    @unittest.expectedFailure
    def test_unhashable_type_gives_protocol_error(self):
        """БАГ для участника №3: если "type" - список или объект,
        validate() падает с TypeError вместо ProtocolError.
        Починка: проверять isinstance(msg["type"], str) до `in VALID_TYPES`.
        Когда починят - уберите декоратор expectedFailure."""
        raw = json.dumps({"type": [], "sender_id": "a", "payload": "",
                          "timestamp": "2026-01-01T00:00:00"})
        with self.assertRaises(ProtocolError):
            protocol.deserialize(raw)


if __name__ == "__main__":
    unittest.main()
