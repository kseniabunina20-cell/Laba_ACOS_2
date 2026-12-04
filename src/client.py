import json
import os
import re
import select
import sys
import time
import uuid

BUS_DIR = os.environ.get("PINGPONG_DIR", "/tmp/pingpong")
TIMEOUT = 10.0
GRACE = 1.0
POLL = 0.1
ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")


class InUseError(Exception):
    pass


def encode(msg):
    return (json.dumps(msg, ensure_ascii=False) + "\n").encode("utf-8")


def decode(line):
    msg = json.loads(line)
    if not isinstance(msg, dict) or "type" not in msg:
        raise ValueError("missing type")
    return msg


def valid_id(value):
    return isinstance(value, str) and bool(ID_RE.match(value))


def server_path(server_id):
    return os.path.join(BUS_DIR, f"server_{server_id}.fifo")


def client_path(client_id):
    return os.path.join(BUS_DIR, f"client_{client_id}.fifo")


def list_servers():
    try:
        names = os.listdir(BUS_DIR)
    except OSError:
        return []
    found = [n[7:-5] for n in names if n.startswith("server_") and n.endswith(".fifo")]
    return sorted(s for s in found if valid_id(s))


def is_alive(path):
    try:
        fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    except OSError:
        return False
    os.close(fd)
    return True


def send_to(path, msg):
    try:
        fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    except OSError:
        return False
    try:
        os.write(fd, encode(msg))
        return True
    except OSError:
        return False
    finally:
        os.close(fd)


class Inbox:
    def __init__(self, path):
        os.makedirs(BUS_DIR, exist_ok=True)
        self.path = path
        self.buf = b""
        try:
            os.mkfifo(path, 0o666)
        except FileExistsError:
            if is_alive(path):
                raise InUseError(path)
            os.unlink(path)
            os.mkfifo(path, 0o666)
        self.fd = os.open(path, os.O_RDWR | os.O_NONBLOCK)

    def close(self):
        os.close(self.fd)
        try:
            os.unlink(self.path)
        except OSError:
            pass

    def read_new(self, wait=0.0):
        select.select([self.fd], [], [], wait)
        try:
            data = os.read(self.fd, 65536)
        except BlockingIOError:
            data = b""
        self.buf += data
        msgs = []
        while b"\n" in self.buf:
            line, self.buf = self.buf.split(b"\n", 1)
            try:
                msgs.append(decode(line.decode("utf-8")))
            except (ValueError, UnicodeDecodeError):
                pass
        return msgs


def is_ping(text):
    return text.strip().lower() == "ping"


def send_ping(inbox, client_id, server_id):
    req = uuid.uuid4().hex[:8]
    msg = {"type": "PING", "req": req, "from": client_id,
           "to": server_id, "ts": time.time()}
    targets = [server_id] if server_id else list_servers()
    sent = [s for s in targets if send_to(server_path(s), msg)]
    replies = {}
    deadline = time.monotonic() + TIMEOUT
    while time.monotonic() < deadline:
        for m in inbox.read_new(POLL):
            if (m.get("type") == "PONG" and m.get("req") == req
                    and m.get("to") == client_id and valid_id(m.get("from"))):
                if not replies and server_id is None:
                    deadline = min(deadline, time.monotonic() + GRACE)
                replies[m["from"]] = m
        if replies and (server_id is not None or len(replies) >= len(sent)):
            break
    return replies


def choose_server(free):
    ids = sorted(free)
    if len(ids) == 1:
        print(f"Connecting to {ids[0]}")
        return ids[0]
    for i, sid in enumerate(ids, 1):
        print(f"  {i}) {sid}")
    while True:
        answer = input("Choose a server (number or id): ").strip()
        if answer in free:
            return answer
        if answer.isdigit() and 1 <= int(answer) <= len(ids):
            return ids[int(answer) - 1]
        print("Error: no such server")


def discover(inbox, client_id):
    replies = send_ping(inbox, client_id, None)
    if not replies:
        print(f"Error: server not found (timeout {TIMEOUT:g} s)")
        return None, False
    free = {s: m for s, m in replies.items() if m.get("status") == "ok"}
    print(f"Servers found: {len(replies)} (free: {len(free)})")
    for sid in sorted(set(replies) - set(free)):
        print(f"Server {sid} is busy")
    if not free:
        print("Error: all servers are busy")
        return None, True
    return choose_server(free), True


def leave(client_id, server):
    if server is not None:
        send_to(server_path(server), {"type": "BYE", "from": client_id, "to": server})


def main():
    client_id = sys.argv[1] if len(sys.argv) > 1 else uuid.uuid4().hex[:4]
    if not valid_id(client_id):
        print("Error: id may contain only letters, digits, '-' and '_'")
        return 1
    try:
        inbox = Inbox(client_path(client_id))
    except InUseError:
        print(f"Error: client id {client_id} is already in use")
        return 1
    except OSError as e:
        print(f"Error: cannot create FIFO: {e}")
        return 1

    print(f"Client {client_id}, FIFO directory {BUS_DIR}. Commands: ping | exit")
    server = None
    try:
        while True:
            line = input(f"[{client_id}] > ").strip()
            if not line:
                continue
            if line.lower() in ("exit", "quit"):
                break
            if not is_ping(line):
                print(f'Error: "{line}" is not a valid command, only ping is accepted')
                continue

            if server is None:
                print("Looking for a server...")
                server, found = discover(inbox, client_id)
                if not found:
                    break
                if server is None:
                    continue
            replies = send_ping(inbox, client_id, server)

            reply = replies.get(server)
            if reply is None:
                print(f"Error: server {server} did not answer (timeout {TIMEOUT:g} s)")
                server = None
                break
            if reply.get("status") != "ok":
                print(f"Error: server {server} answered not ok")
                server = None
                continue
            print(f"PONG from {server}: ok")
    except (KeyboardInterrupt, EOFError):
        print()
    finally:
        leave(client_id, server)
        inbox.close()
        print("Client stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
