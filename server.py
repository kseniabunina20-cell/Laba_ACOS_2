#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import os
import re
import select
import signal
import sys
import threading
import time
from pathlib import Path
from typing import Any

try:
    from config import BUS_DIR as _BUS_DIR
except ImportError:
    _BUS_DIR = os.environ.get("PINGPONG_DIR", "/tmp/pingpong")

DEFAULT_DIR = Path(_BUS_DIR)
DEFAULT_TIMEOUT = 10
DEFAULT_CAPACITY = 100
MAX_MESSAGE_SIZE = 4096

_running = True
_print_lock = threading.Lock()
_clients_lock = threading.Lock()
_seen_clients: set[str] = set()
_active_clients: set[str] = set()
_capacity = DEFAULT_CAPACITY


def log(message: str) -> None:
    with _print_lock:
        print(f"[SERVER] {message}", flush=True)


def safe_id(value: str, label: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", value):
        raise ValueError(
            f"{label}: разрешены латинские буквы, цифры, '_' и '-' (1–32 символа)"
        )
    return value


def ensure_fifo(path: Path) -> None:
    try:
        os.mkfifo(path, 0o600)
    except FileExistsError:
        if not path.is_fifo():
            raise RuntimeError(f"{path} существует, но не является FIFO")
    os.chmod(path, 0o600)


def atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    temporary = path.with_name(path.name + f".{os.getpid()}.tmp")
    try:
        with temporary.open("w", encoding="utf-8") as file:
            json.dump(data, file, ensure_ascii=False, indent=2)
            file.write("\n")
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def check_old_registration(info_path: Path, fifo_path: Path) -> None:
    if not info_path.exists():
        if fifo_path.exists() and not fifo_path.is_fifo():
            raise RuntimeError(f"{fifo_path} существует и не является FIFO")
        return

    try:
        old_info = json.loads(info_path.read_text(encoding="utf-8"))
        old_pid = old_info.get("pid") if isinstance(old_info, dict) else None
    except (OSError, json.JSONDecodeError):
        old_pid = None

    if isinstance(old_pid, int):
        try:
            os.kill(old_pid, 0)
        except ProcessLookupError:
            pass
        except PermissionError:
            raise RuntimeError("Нельзя проверить старый сервер: недостаточно прав")
        else:
            raise RuntimeError(
                f"Сервер с ID {info_path.stem.removeprefix('server_')} "
                f"уже работает (PID {old_pid}). Выберите другой --id."
            )

    try:
        info_path.unlink()
    except FileNotFoundError:
        pass
    if fifo_path.exists():
        if not fifo_path.is_fifo():
            raise RuntimeError(f"{fifo_path} существует и не является FIFO")
        fifo_path.unlink()


def validate_reply_fifo(reply_fifo: str, directory: Path) -> Path:
    path = Path(reply_fifo)
    expected_parent = directory.resolve()
    if path.parent.resolve() != expected_parent:
        raise ValueError("FIFO ответа должен находиться в общем каталоге сервера")
    if not re.fullmatch(r"client_[A-Za-z0-9_-]{1,48}\.fifo", path.name):
        raise ValueError("Недопустимое имя FIFO клиента")
    if not path.is_fifo():
        raise ValueError("FIFO клиента не существует или не является FIFO")
    return path


def send_reply(reply_fifo: str, payload: dict[str, Any], directory: Path) -> None:
    path = validate_reply_fifo(reply_fifo, directory)
    data = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError("Ответ слишком большой")

    fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    try:
        written = os.write(fd, data)
        if written != len(data):
            raise OSError("Не удалось записать ответ целиком")
    finally:
        os.close(fd)


def client_alive(client_id: str, directory: Path) -> bool:
    path = directory / f"client_{client_id}.fifo"
    try:
        fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    except OSError:
        return False
    os.close(fd)
    return True


def prune_clients(directory: Path) -> None:
    for client_id in [c for c in _active_clients if not client_alive(c, directory)]:
        _active_clients.discard(client_id)
        log(f"Клиент {client_id} ушёл")


def has_active_clients(directory: Path) -> bool:
    with _clients_lock:
        prune_clients(directory)
        return bool(_active_clients)


def reply_pong(client_id: str, req: Any, status: str, server_id: str, directory: Path) -> bool:
    payload = {"type": "PONG", "status": status, "req": req,
               "from": server_id, "to": client_id}
    if status != "ok":
        payload["reason"] = "busy"
    try:
        path = directory / f"client_{client_id}.fifo"
        send_reply(str(path), payload, directory)
        return True
    except (OSError, ValueError) as exc:
        log(f"Не удалось ответить клиенту {client_id}: {exc}")
        return False


def handle_bus_message(msg: dict[str, Any], server_id: str, directory: Path) -> None:
    kind = msg.get("type")
    src = msg.get("from")
    dst = msg.get("to")
    if not isinstance(src, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", src):
        log("Отклонён запрос: некорректное поле 'from'")
        return
    if dst is not None and dst != server_id:
        return

    if kind == "PING":
        with _clients_lock:
            prune_clients(directory)
            has_room = src in _active_clients or len(_active_clients) < _capacity
            if dst is not None and has_room:
                _active_clients.add(src)
        status = "ok" if has_room else "not ok"
        if dst is None:
            log(f"Поиск сервера от {src}: {status}")
        else:
            log(f"PING от {src} -> PONG {status}")
        sent = reply_pong(src, msg.get("req"), status, server_id, directory)
        if not sent and dst is not None:
            with _clients_lock:
                _active_clients.discard(src)
    elif kind == "BYE":
        with _clients_lock:
            _active_clients.discard(src)
        log(f"Клиент {src} отключился")
    else:
        log(f"Неизвестный тип сообщения от {src}: {kind!r}")


def process_request(raw_line: bytes, server_id: str, directory: Path) -> None:
    try:
        request = json.loads(raw_line.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        log(f"Некорректный JSON-запрос: {exc}")
        return

    if not isinstance(request, dict):
        log("Отклонён запрос: JSON должен содержать объект")
        return

    if "type" in request:
        handle_bus_message(request, server_id, directory)
        return

    client_id = request.get("client_id")
    reply_fifo = request.get("reply_fifo")
    command = request.get("command")

    if not isinstance(client_id, str):
        log("Отклонён запрос: отсутствует client_id")
        return
    try:
        client_id = safe_id(client_id, "client_id")
    except ValueError as exc:
        log(str(exc))
        return

    if not isinstance(reply_fifo, str) or not isinstance(command, str):
        log(f"Отклонён запрос от {client_id}: нужны reply_fifo и строковая command")
        return

    with _clients_lock:
        first_seen = client_id not in _seen_clients
        _seen_clients.add(client_id)
    if first_seen:
        log(f"Подключился клиент {client_id}")
    else:
        log(f"Запрос от клиента {client_id}")

    if command.strip().lower() == "ping":
        response = {
            "server_id": server_id,
            "client_id": client_id,
            "command": "PONG",
            "message": "PONG",
        }
    else:
        response = {
            "server_id": server_id,
            "client_id": client_id,
            "command": "ERROR",
            "message": "Неизвестная команда. Допустима только PING.",
        }

    try:
        send_reply(reply_fifo, response, directory)
        log(f"Клиенту {client_id} отправлен ответ {response['command']}")
    except (OSError, ValueError) as exc:
        log(f"Не удалось ответить клиенту {client_id}: {exc}")


def request_worker(raw_line: bytes, server_id: str, directory: Path) -> None:
    try:
        process_request(raw_line, server_id, directory)
    except Exception as exc:
        log(f"Внутренняя ошибка при обработке запроса: {exc}")


def stop_handler(_signum: int, _frame: Any) -> None:
    global _running
    _running = False


def remove_files(info_path: Path, fifo_path: Path) -> None:
    for path in (info_path, fifo_path):
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            log(f"Не удалось удалить {path}: {exc}")


def run_server(server_id: str, directory: Path, idle_timeout: int, capacity: int = DEFAULT_CAPACITY) -> int:
    global _running, _capacity
    _capacity = capacity
    server_id = safe_id(server_id, "server_id")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(directory, 0o700)

    fifo_path = directory / f"server_{server_id}.fifo"
    info_path = directory / f"server_{server_id}.json"
    check_old_registration(info_path, fifo_path)
    ensure_fifo(fifo_path)

    fifo_fd = os.open(fifo_path, os.O_RDWR | os.O_NONBLOCK)

    info = {
        "server_id": server_id,
        "pid": os.getpid(),
        "fifo": str(fifo_path.resolve()),
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "transport": "FIFO",
    }

    try:
        atomic_write_json(info_path, info)
    except Exception:
        os.close(fifo_fd)
        remove_files(info_path, fifo_path)
        raise

    _running = True
    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    log(f"Сервер {server_id} запущен (PID {os.getpid()})")
    log(f"Входящий FIFO: {fifo_path}")
    log(f"Файл обнаружения: {info_path}")
    log(f"Если {idle_timeout} секунд не будет запросов, появится вопрос о продолжении.")

    buffer = bytearray()
    last_activity = time.monotonic()
    waiting_for_answer = False
    stdin_buffer = ""

    try:
        while _running:
            timeout = 0.5
            watched = [fifo_fd]
            if waiting_for_answer:
                watched.append(sys.stdin)

            try:
                readable, _, _ = select.select(watched, [], [], timeout)
            except (OSError, ValueError):
                if not _running:
                    break
                raise

            if fifo_fd in readable:
                try:
                    chunk = os.read(fifo_fd, 4096)
                except BlockingIOError:
                    chunk = b""

                if chunk:
                    last_activity = time.monotonic()
                    waiting_for_answer = False
                    buffer.extend(chunk)

                    if len(buffer) > MAX_MESSAGE_SIZE * 4:
                        log("Входной буфер переполнен; очищаю его.")
                        buffer.clear()

                    while b"\n" in buffer:
                        line, _, remainder = buffer.partition(b"\n")
                        buffer = bytearray(remainder)
                        if not line.strip():
                            continue
                        if len(line) > MAX_MESSAGE_SIZE:
                            log("Отклонено слишком большое сообщение.")
                            continue

                        thread = threading.Thread(
                            target=request_worker,
                            args=(bytes(line), server_id, directory),
                            daemon=True,
                        )
                        thread.start()

            if waiting_for_answer and sys.stdin in readable:
                line = sys.stdin.readline()
                if line == "":
                    log("Ввод закрыт, завершаем работу.")
                    break
                stdin_buffer += line
                answer = stdin_buffer.strip().lower()
                stdin_buffer = ""
                if answer in {"да", "д", "y", "yes"}:
                    log("Продолжаем ожидание клиентов.")
                    last_activity = time.monotonic()
                    waiting_for_answer = False
                elif answer in {"нет", "н", "n", "no", "q", "quit", "exit"}:
                    log("Завершаем работу по команде пользователя.")
                    break
                else:
                    print("Введите «да» или «нет»: ", end="", flush=True)

            if (not waiting_for_answer
                    and time.monotonic() - last_activity >= idle_timeout
                    and not has_active_clients(directory)):
                print(
                    f"\n[SERVER] Нет запросов {idle_timeout} секунд. "
                    "Продолжаем работу? (да/нет): ",
                    end="",
                    flush=True,
                )
                waiting_for_answer = True

    finally:
        os.close(fifo_fd)
        remove_files(info_path, fifo_path)
        log(f"Сервер {server_id} остановлен. FIFO и регистрация удалены.")

    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="FIFO-сервер — участник №1")
    parser.add_argument("--id", default=f"server-{os.getpid()}", help="Уникальный ID сервера")
    parser.add_argument("--dir", type=Path, default=DEFAULT_DIR, help="Общий каталог FIFO")
    parser.add_argument(
        "--timeout", type=int, default=DEFAULT_TIMEOUT,
        help="Тайм-аут бездействия в секундах (по умолчанию 10)",
    )
    parser.add_argument(
        "--capacity", type=int, default=DEFAULT_CAPACITY,
        help="Сколько клиентов сервер обслуживает одновременно (по умолчанию 100)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.timeout <= 0:
        print("Ошибка: --timeout должен быть больше нуля.", file=sys.stderr)
        return 2
    try:
        return run_server(args.id, args.dir, args.timeout, args.capacity)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"[SERVER] Ошибка запуска: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
            file.write("\n")
        os.replace(temporary, path)
    finally:
        try:
            temporary.unlink()
        except FileNotFoundError:
            pass


def check_old_registration(info_path: Path, fifo_path: Path) -> None:
    """Не запускаем второй экземпляр с тем же ID, удаляем устаревшую регистрацию."""
    if not info_path.exists():
        if fifo_path.exists() and not fifo_path.is_fifo():
            raise RuntimeError(f"{fifo_path} существует и не является FIFO")
        return

    try:
        old_info = json.loads(info_path.read_text(encoding="utf-8"))
        old_pid = old_info.get("pid") if isinstance(old_info, dict) else None
    except (OSError, json.JSONDecodeError):
        old_pid = None

    if isinstance(old_pid, int):
        try:
            os.kill(old_pid, 0)
        except ProcessLookupError:
            pass  # Старый процесс уже завершился.
        except PermissionError:
            raise RuntimeError("Нельзя проверить старый сервер: недостаточно прав")
        else:
            raise RuntimeError(
                f"Сервер с ID {info_path.stem.removeprefix('server_')} "
                f"уже работает (PID {old_pid}). Выберите другой --id."
            )

    # Регистрация осталась от завершившегося процесса.
    try:
        info_path.unlink()
    except FileNotFoundError:
        pass
    if fifo_path.exists():
        if not fifo_path.is_fifo():
            raise RuntimeError(f"{fifo_path} существует и не является FIFO")
        fifo_path.unlink()


def validate_reply_fifo(reply_fifo: str, directory: Path) -> Path:
    path = Path(reply_fifo)
    expected_parent = directory.resolve()
    if path.parent.resolve() != expected_parent:
        raise ValueError("FIFO ответа должен находиться в общем каталоге сервера")
    if not re.fullmatch(r"client_[A-Za-z0-9_-]{1,48}\.fifo", path.name):
        raise ValueError("Недопустимое имя FIFO клиента")
    if not path.is_fifo():
        raise ValueError("FIFO клиента не существует или не является FIFO")
    return path


def send_reply(reply_fifo: str, payload: dict[str, Any], directory: Path) -> None:
    path = validate_reply_fifo(reply_fifo, directory)
    data = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
    if len(data) > MAX_MESSAGE_SIZE:
        raise ValueError("Ответ слишком большой")

    # Клиент обязан заранее открыть свой FIFO для чтения.
    fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    try:
        written = os.write(fd, data)
        if written != len(data):
            raise OSError("Не удалось записать ответ целиком")
    finally:
        os.close(fd)


def process_request(raw_line: bytes, server_id: str, directory: Path) -> None:
    try:
        request = json.loads(raw_line.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        log(f"Некорректный JSON-запрос: {exc}")
        return

    if not isinstance(request, dict):
        log("Отклонён запрос: JSON должен содержать объект")
        return

    client_id = request.get("client_id")
    reply_fifo = request.get("reply_fifo")
    command = request.get("command")

    if not isinstance(client_id, str):
        log("Отклонён запрос: отсутствует client_id")
        return
    try:
        client_id = safe_id(client_id, "client_id")
    except ValueError as exc:
        log(str(exc))
        return

    if not isinstance(reply_fifo, str) or not isinstance(command, str):
        log(f"Отклонён запрос от {client_id}: нужны reply_fifo и строковая command")
        return

    with _clients_lock:
        first_seen = client_id not in _seen_clients
        _seen_clients.add(client_id)
    if first_seen:
        log(f"Подключился клиент {client_id}")
    else:
        log(f"Запрос от клиента {client_id}")

    if command.strip().lower() == "ping":
        response = {
            "server_id": server_id,
            "client_id": client_id,
            "command": "PONG",
            "message": "PONG",
        }
    else:
        response = {
            "server_id": server_id,
            "client_id": client_id,
            "command": "ERROR",
            "message": "Неизвестная команда. Допустима только PING.",
        }

    try:
        send_reply(reply_fifo, response, directory)
        log(f"Клиенту {client_id} отправлен ответ {response['command']}")
    except (OSError, ValueError) as exc:
        log(f"Не удалось ответить клиенту {client_id}: {exc}")


def request_worker(raw_line: bytes, server_id: str, directory: Path) -> None:
    """Отдельный поток обработки каждого принятого сообщения."""
    try:
        process_request(raw_line, server_id, directory)
    except Exception as exc:
        log(f"Внутренняя ошибка при обработке запроса: {exc}")


def stop_handler(_signum: int, _frame: Any) -> None:
    global _running
    _running = False


def remove_files(info_path: Path, fifo_path: Path) -> None:
    for path in (info_path, fifo_path):
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            log(f"Не удалось удалить {path}: {exc}")


def run_server(server_id: str, directory: Path, idle_timeout: int) -> int:
    global _running
    server_id = safe_id(server_id, "server_id")
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(directory, 0o700)

    fifo_path = directory / f"server_{server_id}.fifo"
    info_path = directory / f"server_{server_id}.json"
    check_old_registration(info_path, fifo_path)
    ensure_fifo(fifo_path)

    # O_RDWR не даёт FIFO получать EOF, когда временно нет писателей.
    # O_NONBLOCK позволяет использовать select() и не зависать на чтении.
    fifo_fd = os.open(fifo_path, os.O_RDWR | os.O_NONBLOCK)

    info = {
        "server_id": server_id,
        "pid": os.getpid(),
        "fifo": str(fifo_path.resolve()),
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "transport": "FIFO",
    }

    try:
        atomic_write_json(info_path, info)
    except Exception:
        os.close(fifo_fd)
        remove_files(info_path, fifo_path)
        raise

    _running = True
    signal.signal(signal.SIGINT, stop_handler)
    signal.signal(signal.SIGTERM, stop_handler)

    log(f"Сервер {server_id} запущен (PID {os.getpid()})")
    log(f"Входящий FIFO: {fifo_path}")
    log(f"Файл обнаружения: {info_path}")
    log(f"Если {idle_timeout} секунд не будет запросов, появится вопрос о продолжении.")

    buffer = bytearray()
    last_activity = time.monotonic()
    waiting_for_answer = False
    stdin_buffer = ""

    try:
        while _running:
            timeout = 0.5
            watched = [fifo_fd]
            if waiting_for_answer:
                watched.append(sys.stdin)

            try:
                readable, _, _ = select.select(watched, [], [], timeout)
            except (OSError, ValueError):
                if not _running:
                    break
                raise

            if fifo_fd in readable:
                try:
                    chunk = os.read(fifo_fd, 4096)
                except BlockingIOError:
                    chunk = b""

                if chunk:
                    last_activity = time.monotonic()
                    waiting_for_answer = False
                    buffer.extend(chunk)

                    if len(buffer) > MAX_MESSAGE_SIZE * 4:
                        log("Входной буфер переполнен; очищаю его.")
                        buffer.clear()

                    while b"\n" in buffer:
                        line, _, remainder = buffer.partition(b"\n")
                        buffer = bytearray(remainder)
                        if not line.strip():
                            continue
                        if len(line) > MAX_MESSAGE_SIZE:
                            log("Отклонено слишком большое сообщение.")
                            continue

                        thread = threading.Thread(
                            target=request_worker,
                            args=(bytes(line), server_id, directory),
                            daemon=True,
                        )
                        thread.start()

            if waiting_for_answer and sys.stdin in readable:
                stdin_buffer += sys.stdin.readline()
                answer = stdin_buffer.strip().lower()
                stdin_buffer = ""
                if answer in {"да", "д", "y", "yes"}:
                    log("Продолжаем ожидание клиентов.")
                    last_activity = time.monotonic()
                    waiting_for_answer = False
                elif answer in {"нет", "н", "n", "no", "q", "quit", "exit"}:
                    log("Завершаем работу по команде пользователя.")
                    break
                else:
                    print("Введите «да» или «нет»: ", end="", flush=True)

            if not waiting_for_answer and time.monotonic() - last_activity >= idle_timeout:
                print(
                    f"\n[SERVER] Нет запросов {idle_timeout} секунд. "
                    "Продолжаем работу? (да/нет): ",
                    end="",
                    flush=True,
                )
                waiting_for_answer = True

    finally:
        os.close(fifo_fd)
        remove_files(info_path, fifo_path)
        log(f"Сервер {server_id} остановлен. FIFO и регистрация удалены.")

    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="FIFO-сервер — участник №1")
    parser.add_argument("--id", default=f"server-{os.getpid()}", help="Уникальный ID сервера")
    parser.add_argument("--dir", type=Path, default=DEFAULT_DIR, help="Общий каталог FIFO")
    parser.add_argument(
        "--timeout", type=int, default=DEFAULT_TIMEOUT,
        help="Тайм-аут бездействия в секундах (по умолчанию 10)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.timeout <= 0:
        print("Ошибка: --timeout должен быть больше нуля.", file=sys.stderr)
        return 2
    try:
        return run_server(args.id, args.dir, args.timeout)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"[SERVER] Ошибка запуска: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
