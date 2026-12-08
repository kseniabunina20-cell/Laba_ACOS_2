import json
import os
import shutil
from contextlib import contextmanager

import protocol

try:
    import fcntl
except ImportError:
    fcntl = None

DEFAULT_PATH = "history.jsonl"
SENT = "sent"
RECEIVED = "received"


class History:
    def __init__(self, path: str = DEFAULT_PATH):
        self.path = path
        self.skipped = 0

    @contextmanager
    def _locked(self, mode):
        with open(self.path, mode, encoding="utf-8") as f:
            if fcntl:
                fcntl.flock(f, fcntl.LOCK_EX if mode != "r" else fcntl.LOCK_SH)
            try:
                yield f
            finally:
                if fcntl:
                    fcntl.flock(f, fcntl.LOCK_UN)

    def append(self, msg: dict, direction: str = "") -> dict:
        protocol.validate(msg)
        record = dict(msg)
        record.setdefault("timestamp", protocol.now_iso())
        if direction:
            record["direction"] = direction
        with self._locked("a") as f:
            f.write(json.dumps(record, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())
        return record

    def read_all(self, limit: int = 0) -> list:
        self.skipped = 0
        if not os.path.exists(self.path):
            return []
        result = []
        try:
            with self._locked("r") as f:
                for line in f:
                    if not line.strip():
                        continue
                    try:
                        result.append(protocol.deserialize(line))
                    except protocol.ProtocolError:
                        self.skipped += 1
        except (UnicodeDecodeError, OSError):
            self._quarantine()
            return []
        return result[-limit:] if limit > 0 else result

    def _quarantine(self) -> None:
        try:
            shutil.move(self.path, self.path + ".corrupt")
        except OSError:
            pass


def format_entry(entry: dict) -> str:
    arrow = {"sent": "->", "received": "<-"}.get(entry.get("direction"), "  ")
    extra = f" status={entry['status']}" if "status" in entry else ""
    return (f"{entry.get('timestamp', '?')} {arrow} {entry['type']} "
            f"{entry['from']} -> {entry.get('to')}{extra}")