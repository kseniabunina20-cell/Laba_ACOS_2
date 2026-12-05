import json
import os
import shutil
from contextlib import contextmanager

import protocol 
from protocol import CHAT_MESSAGE, GET_HISTORY, HISTORY, make_message

try:
    import fcntl
except ImportError:
    fcntl = None

DEFAULT_PATH = "history.jsonl"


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

    def append(self, msg: dict) -> None:
        """Сохранить сообщение в файл."""
        protocol.validate(msg)
        with self._locked("a") as f:
            f.write(json.dumps(msg, ensure_ascii=False) + "\n")
            f.flush()
            os.fsync(f.fileno())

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



def handle_chat_message(history: History, msg: dict) -> dict:
    history.append(msg)
    return make_message(CHAT_MESSAGE, "server", "сохранено")


def handle_get_history(history: History, msg: dict) -> dict:
    try:
        limit = int(msg["payload"] or 0)
    except (TypeError, ValueError):
        limit = 0
    return make_message(HISTORY, "server", history.read_all(limit))
