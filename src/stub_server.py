import sys
import time
from client import (Inbox, InUseError, client_path, is_alive, send_to,
                    server_path, valid_id)


def ask_continue():
    try:
        answer = input("No clients connected. Continue working? (y/n): ").strip().lower()
    except EOFError:
        return False
    return answer in ("y", "yes")


def prune(clients):
    for c in [c for c in clients if not is_alive(client_path(c))]:
        clients.discard(c)
        print(f"Client {c} is gone")


def main():
    server_id = sys.argv[1] if len(sys.argv) > 1 else "S1"
    try:
        capacity = int(sys.argv[2]) if len(sys.argv) > 2 else 100
        idle_limit = float(sys.argv[3]) if len(sys.argv) > 3 else 60.0
    except ValueError:
        print("Error: capacity must be an integer and idle timeout a number")
        return 1
    if not valid_id(server_id):
        print("Error: id may contain only letters, digits, '-' and '_'")
        return 1
    try:
        inbox = Inbox(server_path(server_id))
    except InUseError:
        print(f"Error: server id {server_id} is already in use")
        return 1
    except OSError as e:
        print(f"Error: cannot create FIFO: {e}")
        return 1

    clients = set()
    last_activity = time.monotonic()
    print(f"Server {server_id} is ready (capacity {capacity})")

    def reply(src, req, status):
        msg = {"type": "PONG", "status": status, "req": req,
               "from": server_id, "to": src}
        if status != "ok":
            msg["reason"] = "busy"
        return send_to(client_path(src), msg)

    try:
        while True:
            for m in inbox.read_new(0.1):
                kind = m.get("type")
                src = m.get("from")
                dst = m.get("to")
                if not valid_id(src):
                    continue
                if kind == "PING" and dst is None:
                    prune(clients)
                    has_room = src in clients or len(clients) < capacity
                    print(f"Discovery ping from {src}: {'ok' if has_room else 'not ok'}")
                    reply(src, m.get("req"), "ok" if has_room else "not ok")
                    last_activity = time.monotonic()
                elif kind == "PING" and dst == server_id:
                    prune(clients)
                    if src in clients or len(clients) < capacity:
                        clients.add(src)
                        print(f"PING from {src} -> PONG ok")
                        if not reply(src, m.get("req"), "ok"):
                            clients.discard(src)
                    else:
                        print(f"PING from {src} -> PONG not ok (busy)")
                        reply(src, m.get("req"), "not ok")
                    last_activity = time.monotonic()
                elif kind == "BYE" and dst == server_id:
                    clients.discard(src)
                    print(f"Client {src} disconnected")
                    last_activity = time.monotonic()
            if not clients and time.monotonic() - last_activity >= idle_limit:
                if not ask_continue():
                    break
                last_activity = time.monotonic()
    except KeyboardInterrupt:
        print()
    finally:
        inbox.close()
        print("Server stopped.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
