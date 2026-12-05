import json
from datetime import datetime, timezone

PING = "PING"
PONG = "PONG"
CHAT_MESSAGE = "CHAT_MESSAGE"
GET_HISTORY = "GET_HISTORY"
HISTORY = "HISTORY"
ERROR = "ERROR"

VALID_TYPES = {PING, PONG, CHAT_MESSAGE, GET_HISTORY, HISTORY, ERROR}
REQUIRED_FIELDS = ("type", "sender_id", "payload", "timestamp")
MAX_LINE_BYTES = 64 * 1024


class ProtocolError(ValueError):
    """Сообщение не соответствует протоколу."""


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def make_message(msg_type: str, sender_id: str, payload=""):
    msg = {
        "type": msg_type,
        "sender_id": sender_id,
        "payload": payload,
        "timestamp": now_iso(),
    }
    validate(msg)
    return msg


def make_ping(sender_id: str):
    return make_message(PING, sender_id)


def make_pong(sender_id: str, reply_to: str = ""):
    return make_message(PONG, sender_id, reply_to)


def make_error(sender_id: str, text: str):
    return make_message(ERROR, sender_id, text)


def validate(msg) -> None:
    if not isinstance(msg, dict):
        raise ProtocolError("сообщение должно быть JSON-объектом")
    for field in REQUIRED_FIELDS:
        if field not in msg:
            raise ProtocolError(f"нет поля '{field}'")
    if msg["type"] not in VALID_TYPES:
        raise ProtocolError(f"неизвестный тип сообщения: {msg['type']!r}")
    if not isinstance(msg["sender_id"], str) or not msg["sender_id"]:
        raise ProtocolError("sender_id должен быть непустой строкой")
    if not isinstance(msg["timestamp"], str):
        raise ProtocolError("timestamp должен быть строкой")
    try:
        datetime.fromisoformat(msg["timestamp"])
    except ValueError:
        raise ProtocolError("timestamp не в формате ISO 8601")
    if msg["type"] == CHAT_MESSAGE and not (
        isinstance(msg["payload"], str) and msg["payload"].strip()
    ):
        raise ProtocolError("CHAT_MESSAGE: payload должен быть непустой строкой")
    if msg["type"] == HISTORY and not isinstance(msg["payload"], list):
        raise ProtocolError("HISTORY: payload должен быть списком")


def serialize(msg) -> bytes:
    """dict -> bytes (одна строка JSON + '\n')."""
    validate(msg)
    return (json.dumps(msg, ensure_ascii=False) + "\n").encode("utf-8")


def deserialize(data) -> dict:
    if isinstance(data, bytes):
        if len(data) > MAX_LINE_BYTES:
            raise ProtocolError("сообщение слишком длинное")
        try:
            data = data.decode("utf-8")
        except UnicodeDecodeError:
            raise ProtocolError("не удалось декодировать UTF-8")
    data = data.strip()
    if not data:
        raise ProtocolError("пустое сообщение")
    try:
        msg = json.loads(data)
    except json.JSONDecodeError as e:
        raise ProtocolError(f"некорректный JSON: {e.msg}")
    validate(msg)
    return msg
