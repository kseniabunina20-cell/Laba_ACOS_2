#!/usr/bin/env python3
"""
server.py — участник №1: серверная часть IPC-приложения на FIFO.

Только Linux/Ubuntu. TCP и socket здесь НЕ используются.

Архитектура:
  * Каждый сервер создаёт собственный входящий FIFO:
        <каталог>/server_<SERVER_ID>.fifo
  * Сервер публикует JSON-файл регистрации:
        <каталог>/server_<SERVER_ID>.json
    Клиент может обнаружить все работающие серверы, просмотрев эти файлы.
  * Клиент создаёт собственный FIFO для ответа и отправляет серверу
    JSON-запрос с полями client_id, reply_fifo и command.
  * Сервер отвечает в reply_fifo клиента.

Формат запроса (одна JSON-строка, заканчивается символом \\n):
{
  "client_id": "client-123",
  "reply_fifo": "/tmp/fifo_ipc/client_client-123.fifo",
  "command": "PING"
}

Формат ответа:
{
  "server_id": "server-1",
  "client_id": "client-123",
  "command": "PONG",
  "message": "PONG"
}

Ожидаемый контракт с client.py:
  1. Клиент создаёт свой FIFO ответа.
  2. Клиент читает server_*.json и выбирает сервер.
  3. Клиент записывает JSON-запрос в FIFO выбранного сервера.
  4. Клиент ожидает JSON-ответ в своём FIFO.

Пример запуска:
  python3 server.py --id server-1
  python3 server.py --id server-2

Можно открыть несколько терминалов и запустить несколько серверов.
По умолчанию общий каталог: /tmp/fifo_ipc
"""

from __future__ import annotations

import argparse
import json
import os
import re
import select
import signal
import sys
import time
import uuid
from pathlib import Path
from typing import Any


DEFAULT_DIR = Path("/tmp/fifo_ipc")
DEFAULT_IDLE_TIMEOUT = 10
MAX_MESSAGE_SIZE = 64 * 1024

_running = True


def log(message: str) -> None:
    """Единый формат сообщений сервера."""
    print(f"[SERVER] {message}", flush=True)


def safe_id(value: str) -> str:
    """Разрешаем безопасные символы в ID, чтобы ID нельзя было использовать как путь."""
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,48}", value):
        raise ValueError("ID может содержать только латинские буквы, цифры, '_' и '-' (до 48 символов)")
    return value


def ensure_fifo(path: Path) -> None:
    """Создать FIFO, если его ещё нет; проверить тип существующего объекта."""
    try:
        os.mkfifo(path, 0o600)
    except FileExistsError:
        if not path.is_fifo():
            raise RuntimeError(f"{path} уже существует, но это не FIFO")
    os.chmod(path, 0o600)


def write_json_line(fd: int, payload: dict[str, Any]) -> None:
    """Записать один JSON-объект в уже открытый файловый дескриптор."""
    data = (json.dumps(payload, ensure_ascii=False) + "\n").encode("utf-8")
    view = memoryview(data)
    while view:
        written = os.write(fd, view)
        view = view[written:]


def publish_server_info(info_path: Path, data: dict[str, Any]) -> None:
    """Атомарно опубликовать регистрацию сервера."""
    temp_path = info_path.with_suffix(info_path.suffix + f".{os.getpid()}.tmp")
    with open(temp_path, "w", encoding="utf-8") as file:
        json.dump(data, file, ensure_ascii=False, indent=2)
        file.write("\n")
    os.replace(temp_path, info_path)


def remove_own_registration(info_path: Path, fifo_path: Path) -> None:
    """Удалить только файлы текущего сервера."""
    for path in (info_path, fifo_path):
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        except OSError as exc:
            log(f"Не удалось удалить {path}: {exc}")


def send_reply(reply_fifo: str, payload: dict[str, Any], directory: Path) -> None:
    """
    Отправить ответ в FIFO клиента.
    O_WRONLY | O_NONBLOCK не позволяет серверу зависнуть, если клиент
    уже завершился или ещё не открыл свой FIFO для чтения.
    """
    path = Path(reply_fifo)

    # Клиентский FIFO должен находиться в том же каталоге обмена.
    # Это ограничивает случайную запись в произвольные файлы системы.
    try:
        if path.parent.resolve() != directory.resolve():
            raise ValueError("reply_fifo находится вне общего каталога FIFO")
        if not path.is_fifo():
            raise ValueError("указанный reply_fifo не существует или не является FIFO")
    except OSError as exc:
        raise ValueError(f"не удалось проверить reply_fifo: {exc}") from exc

    fd = os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    try:
        write_json_line(fd, payload)
    finally:
        os.close(fd)


def process_request(raw_line: bytes, server_id: str, directory: Path) -> None:
    """Разобрать запрос клиента и отправить PONG либо сообщение об ошибке."""
    try:
        request = json.loads(raw_line.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        log(f"Получено некорректное JSON-сообщение: {exc}")
        return

    if not isinstance(request, dict):
        log("Отклонён запрос: корневое значение JSON должно быть объектом")
        return

    client_id = request.get("client_id")
    reply_fifo = request.get("reply_fifo")
    command = request.get("command")

    if not isinstance(client_id, str) or not client_id.strip():
        log("Отклонён запрос: отсутствует корректный client_id")
        return
    if not isinstance(reply_fifo, str) or not reply_fifo:
        log(f"Отклонён запрос от {client_id}: отсутствует reply_fifo")
        return
    if not isinstance(command, str):
        log(f"Отклонён запрос от {client_id}: команда должна быть строкой")
        return

    normalized_command = command.strip().lower()
    log(f"Получена команда от клиента {client_id}: {command!r}")

    if normalized_command == "ping":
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
        log(f"Ответ отправлен клиенту {client_id}: {response['command']}")
    except (OSError, ValueError) as exc:
        log(f"Не удалось отправить ответ клиенту {client_id}: {exc}")


def handle_signal(signum: int, _frame: Any) -> None:
    """Корректное завершение по Ctrl+C или SIGTERM."""
    global _running
    _running = False


def run_server(server_id: str, directory: Path, idle_timeout: int) -> int:
    global _running

    server_id = safe_id(server_id)
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(directory, 0o700)

    fifo_path = directory / f"server_{server_id}.fifo"
    info_path = directory / f"server_{server_id}.json"

    # Для нескольких серверов ID должны быть уникальными.
    if info_path.exists():
        try:
            old_info = json.loads(info_path.read_text(encoding="utf-8"))
            old_pid = old_info.get("pid")
            if isinstance(old_pid, int):
                try:
                    os.kill(old_pid, 0)
                except ProcessLookupError:
                    pass
                else:
                    raise RuntimeError(
                        f"Сервер с ID {server_id!r} уже запущен (PID {old_pid}). "
                        "Выберите другой --id."
                    )
        except json.JSONDecodeError:
            log("Предупреждение: повреждён старый файл регистрации; он будет заменён.")

    ensure_fifo(fifo_path)

    # O_RDWR для FIFO в Linux: сервер не получает EOF, когда временно
    # нет писателей-клиентов. O_NONBLOCK не даёт open/read зависнуть.
    fifo_fd = os.open(fifo_path, os.O_RDWR | os.O_NONBLOCK)

    server_info = {
        "server_id": server_id,
        "pid": os.getpid(),
        "fifo": str(fifo_path.resolve()),
        "started_at": time.strftime("%Y-%m-%d %H:%M:%S"),
        "transport": "FIFO",
    }

    try:
        publish_server_info(info_path, server_info)
    except Exception:
        os.close(fifo_fd)
        remove_own_registration(info_path, fifo_path)
        raise

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    log(f"Сервер {server_id} запущен.")
    log(f"PID: {os.getpid()}")
    log(f"Входящий FIFO: {fifo_path}")
    log(f"Регистрация: {info_path}")
    log(f"Тайм-аут бездействия: {idle_timeout} сек.")
    log("Ожидание клиентов. Для завершения можно нажать Ctrl+C.")

    last_activity = time.monotonic()
    buffer = bytearray()

    try:
        while _running:
            elapsed = time.monotonic() - last_activity
            remaining = max(0.0, idle_timeout - elapsed)

            # Одновременно ждём данные FIFO и ввод пользователя в терминале.
            readable, _, _ = select.select([fifo_fd, sys.stdin], [], [], remaining)

            if fifo_fd in readable:
                try:
                    chunk = os.read(fifo_fd, 4096)
                except BlockingIOError:
                    chunk = b""

                if chunk:
                    last_activity = time.monotonic()
                    buffer.extend(chunk)

                    if len(buffer) > MAX_MESSAGE_SIZE:
                        log("Отклонено слишком большое сообщение; буфер очищен.")
                        buffer.clear()

                    # FIFO — поток байтов, поэтому разделяем сообщения по '\\n'.
                    while b"\n" in buffer:
                        line, _, rest = buffer.partition(b"\n")
                        buffer = bytearray(rest)
                        if line.strip():
                            process_request(line, server_id, directory)

            if sys.stdin in readable:
                answer = sys.stdin.readline().strip().lower()
                if answer in {"q", "quit", "exit", "нет", "н", "выход"}:
                    log("Получена команда завершения.")
                    break
                elif answer in {"y", "yes", "да", "д", "continue", "работаем"}:
                    last_activity = time.monotonic()
                    log("Продолжаем ожидание клиентов.")
                elif answer:
                    log("Введите 'да' для продолжения или 'нет' для завершения.")

            # Если за заданное время не было активности, спрашиваем пользователя.
            if time.monotonic() - last_activity >= idle_timeout:
                print(
                    f"\n[SERVER] Нет активности {idle_timeout} секунд. "
                    "Продолжаем работу? (да/нет): ",
                    end="",
                    flush=True,
                )
                # Не блокируем обработку FIFO: ответ читается в следующем цикле.
                last_activity = time.monotonic()

    finally:
        os.close(fifo_fd)
        remove_own_registration(info_path, fifo_path)
        log(f"Сервер {server_id} остановлен, FIFO и регистрация удалены.")

    return 0


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="FIFO-сервер для лабораторной работы (участник №1)"
    )
    parser.add_argument(
        "--id",
        default=f"server-{os.getpid()}",
        help="Уникальный ID сервера, например server-1",
    )
    parser.add_argument(
        "--dir",
        type=Path,
        default=DEFAULT_DIR,
        help=f"Общий каталог FIFO и регистрации (по умолчанию {DEFAULT_DIR})",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=DEFAULT_IDLE_TIMEOUT,
        help="Время бездействия до вопроса о продолжении работы, секунд (по умолчанию 10)",
    )
    return parser.parse_args()


def main() -> int:
    args = parse_args()
    if args.timeout <= 0:
        print("Ошибка: --timeout должен быть положительным числом.", file=sys.stderr)
        return 2

    try:
        return run_server(args.id, args.dir, args.timeout)
    except (OSError, RuntimeError, ValueError) as exc:
        print(f"[SERVER] Ошибка запуска: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
