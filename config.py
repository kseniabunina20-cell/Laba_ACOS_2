import os

BUS_DIR = os.environ.get("PINGPONG_DIR", "/tmp/pingpong")

CLIENT_TIMEOUT = 10.0

SERVER_IDLE_TIMEOUT = 10.0

HISTORY_FILE = "history.jsonl"

ENCODING = "utf-8"
