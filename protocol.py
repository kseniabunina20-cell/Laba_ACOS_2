import json
import re
import uuid
from datetime import datetime, timezone

PING = "PING"
PONG = "PONG"
BYE = "BYE"

VALID_TYPES = {PING, PONG, BYE}
STATUS_OK = "ok"
STATUS_NOT_OK = "not ok"
VALID_STATUSES = {STATUS_OK, STATUS_NOT_OK}

ID_PATTERN = re.compile(r"[A-Za-z0-9_-]{1,32}")
MAX_LINE_BYTES = 4096


class ProtocolError(ValueError):
    pass


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def new_req_id() -> str:
    return uuid.uuid4().hex[:8]


def make_ping(client_id: str, server_id=None, req=None) -> dict:
    msg = {
        "type": PING,
        "from": client_id,
        "to": server_id,
        "req": req if req is not None else new_req_id(),
        "timestamp": now_iso(),
    }
    validate(msg)
    return msg


def make_bye(client_id: str, server_id=None) -> dict:
    msg = {"type": BYE, "from": client_id, "to": server_id, "timestamp": now_iso()}
    validate(msg)
    return msg


def make_pong(server_id: str, client_id: str, req=None, status: str = STATUS_OK) -> dict:
    msg = {
        "type": PONG,
        "status": status,
        "req": req,
        "from": server_id,
        "to": client_id,
        "timestamp": now_iso(),
    }
    if status != STATUS_OK:
        msg["reason"] = "busy"
    validate(msg)
    return msg


def _check_id(value, name: str, allow_none: bool = False) -> None:
    if value is None and allow_none:
        return
    if not isinstance(value, str) or not ID_PATTERN.fullmatch(value):
        raise ProtocolError(
            f"поле '{name}': латинские буквы, цифры, '_' и '-' (1–32 символа)"
        )


def validate(msg) -> None:
    """Проверка структуры и типов. При ошибке — ProtocolError."""
    if not isinstance(msg, dict):
        raise ProtocolError("сообщение должно быть JSON-объектом")
    if "type" not in msg:
        raise ProtocolError("нет поля 'type'")
    if not isinstance(msg["type"], str) or msg["type"] not in VALID_TYPES:
        raise ProtocolError(f"неизвестный тип сообщения: {msg['type']!r}")

    if "from" not in msg:
        raise ProtocolError("нет поля 'from'")
    _check_id(msg["from"], "from")
    _check_id(msg.get("to"), "to", allow_none=(msg["type"] != PONG))

    if "timestamp" in msg:
        if not isinstance(msg["timestamp"], str):
            raise ProtocolError("timestamp должен быть строкой")
        try:
            datetime.fromisoformat(msg["timestamp"])
        except ValueError:
            raise ProtocolError("timestamp не в формате ISO 8601")

    if msg["type"] == PONG and msg.get("status") not in VALID_STATUSES:
        raise ProtocolError("PONG: status должен быть 'ok' или 'not ok'")


def serialize(msg: dict) -> bytes:
    validate(msg)
    data = (json.dumps(msg, ensure_ascii=False) + "\n").encode("utf-8")
    if len(data) > MAX_LINE_BYTES:
        raise ProtocolError("сообщение слишком длинное")
    return data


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