#!/usr/bin/env python3
"""
server.py — участник №1. Сервер на FIFO и файловых дескрипторах для Linux/Ubuntu.

TCP/socket не используются.

Архитектура:
  * Входящий канал сервера: server_<SERVER_ID>.fifo
  * Файл обнаружения сервера: server_<SERVER_ID>.json
  * Отдельный ответный FIFO каждого клиента: client_<CLIENT_ID>.fifo

Клиент должен:
  1. Создать client_<CLIENT_ID>.fifo в общем каталоге.
  2. Открыть его для чтения ДО отправки запроса.
  3. Найти server_*.json и выбрать сервер.
  4. Одной записью отправить JSON + '\\n' в FIFO сервера.
  5. Прочитать JSON-ответ из своего FIFO.

Запрос:
{"client_id":"client-1",
 "reply_fifo":"/tmp/fifo_ipc/client_client-1.fifo",
 "command":"PING"}

Ответ на PING:
{"server_id":"server-1","client_id":"client-1",
 "command":"PONG","message":"PONG"}

Запуск нескольких серверов:
  python3 server.py --id server-1
  python3 server.py --id server-2

Завершение: Ctrl+C или ответ «нет» на вопрос после периода бездействия.
"""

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

DEFAULT_DIR = Path("/tmp/fifo_ipc")
DEFAULT_TIMEOUT = 10
MAX_MESSAGE_SIZE = 4096  # Не превышаем типичный PIPE_BUF для атомарной записи FIFO.

_running = True
_print_lock = threading.Lock()
_clients_lock = threading.Lock()
_seen_clients: set[str] = set()


def log(message: str) -> None:
    with _print_lock:
        print(f"[SERVER] {message}", flush=True)


def safe_id(value: str, label: str) -> str:
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", value):
        raise ValueError(
            f"{label}: разрешены латинские буквы, цифры, '_' и '-' (1–48 символов)"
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
