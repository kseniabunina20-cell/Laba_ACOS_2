import json
import os
import select
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

for _folder in (ROOT, os.path.join(ROOT, "src")):
    if os.path.isdir(_folder) and _folder not in sys.path:
        sys.path.insert(0, _folder)


def find_script(*names):
    for folder in (ROOT, os.path.join(ROOT, "src")):
        for name in names:
            path = os.path.join(folder, name)
            if os.path.isfile(path):
                return path
    raise FileNotFoundError(f"Не найден ни один из файлов: {names}")


def server_script():
    return find_script("server.py", "server (2).py")


def start_process(script, args, env=None):
    full_env = dict(os.environ)
    if env:
        full_env.update(env)
    return subprocess.Popen(
        [sys.executable, script, *args],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT, text=True, env=full_env,
    )


def stop_process(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()
    try:
        proc.stdin.close()
    except OSError:
        pass
    out = proc.stdout.read()
    proc.stdout.close()
    return out


def wait_for_path(path, timeout=5.0):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if os.path.exists(path):
            return True
        time.sleep(0.05)
    return False


def run_client(script, client_id, commands, bus_dir, timeout=40):
    env = dict(os.environ, PINGPONG_DIR=bus_dir, PYTHONIOENCODING="utf-8")
    result = subprocess.run(
        [sys.executable, script, client_id],
        input="\n".join(commands) + "\n",
        capture_output=True, text=True, encoding="utf-8", timeout=timeout, env=env,
    )
    return result.stdout + result.stderr


def read_json_line(fd, timeout=5.0):
    buf = b""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline and b"\n" not in buf:
        ready, _, _ = select.select([fd], [], [], 0.2)
        if ready:
            buf += os.read(fd, 4096)
    if b"\n" not in buf:
        return None
    return json.loads(buf.split(b"\n", 1)[0].decode("utf-8"))
