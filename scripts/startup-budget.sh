#!/usr/bin/env bash
# Release-binary startup budget. Does not start Docker.
# A new database and a resume must each answer SELECT 1 within 0.100s.
# On Linux, Private_Dirty + Private_Clean must be at most 3072 kB.
set -euo pipefail

BIN="${1:-target/release/osd1}"
if [[ ! -f "$BIN" ]]; then
  echo "missing binary: $BIN" >&2
  exit 1
fi
if [[ "$BIN" != /* ]]; then
  BIN="$(pwd)/$BIN"
fi

ROOT=$(mktemp -d)
chmod 700 "$ROOT"
PID_FILE="$ROOT/server.pid"
: >"$PID_FILE"

stop_recorded() {
  local pid i
  [[ -s "$PID_FILE" ]] || return 0
  pid=$(cat "$PID_FILE")
  [[ "$pid" =~ ^[0-9]+$ ]] || return 0
  kill "$pid" 2>/dev/null || return 0
  i=0
  while [ "$i" -lt 20 ]; do
    kill -0 "$pid" 2>/dev/null || return 0
    i=$((i + 1))
    sleep 0.1
  done
  kill -9 "$pid" 2>/dev/null || true
}

cleanup() {
  stop_recorded
  rm -rf "$ROOT"
}
trap cleanup EXIT

python3 - "$BIN" "$ROOT" "$PID_FILE" <<'PY'
import os
import pty
import re
import signal
import socket
import subprocess
import sys
import threading
import time
import tty
from urllib.parse import urlparse

bin_path, root, pid_file = sys.argv[1:]
empty = os.path.join(root, "empty")
os.mkdir(empty, 0o700)

BUDGET_NS = 100_000_000
HANG_S = 5.0
BODY = b'{"sql":"SELECT 1 AS n"}'
QUERY_PATH = "/accounts/a/d1/database/b/query"
DB_RE = re.compile(r"osd1 listening on \S+ database (.+)")
ADDR_RE = re.compile(r"listening on (\S+)")
RAFT_SUFFIX = re.compile(r"\s+raft node \d+ at \S+$")

procs = []


def publish(pid):
    with open(pid_file, "w") as fh:
        fh.write(str(pid))
        fh.flush()


def stop(proc):
    if proc.poll() is not None:
        return
    try:
        proc.send_signal(signal.SIGTERM)
    except ProcessLookupError:
        return
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=2)


class Capture:
    def __init__(self, fd):
        self.buf = bytearray()
        self.lock = threading.Lock()
        self.ready = threading.Event()
        self.eof = False
        self.thread = threading.Thread(target=self._read, args=(fd,), daemon=True)
        self.thread.start()

    def _read(self, fd):
        while True:
            try:
                chunk = os.read(fd, 4096)
            except OSError:
                break
            if not chunk:
                break
            with self.lock:
                self.buf.extend(chunk)
            self.ready.set()
        with self.lock:
            self.eof = True
        self.ready.set()

    def text(self):
        with self.lock:
            return self.buf.decode("utf-8", "replace")


def filtered_env():
    return {key: value for key, value in os.environ.items() if not key.startswith("OSD1_")}


def spawn(args, env, stdout):
    err_r, err_w = os.pipe()
    try:
        proc = subprocess.Popen(
            args,
            cwd=empty,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=stdout,
            stderr=err_w,
            start_new_session=True,
        )
    except Exception:
        os.close(err_r)
        raise
    finally:
        os.close(err_w)
    procs.append(proc)
    return proc, err_r


def elapsed_ns(start):
    return time.perf_counter_ns() - start


def hang(start):
    return (time.perf_counter_ns() - start) / 1_000_000_000 >= HANG_S


def parse_url(line):
    parsed = urlparse(line.strip())
    if parsed.scheme != "http" or not parsed.hostname or parsed.port is None:
        raise RuntimeError(f"expected an http URL with a port, got {line!r}")
    return parsed.hostname, parsed.port


def parse_addr(addr):
    if addr.startswith("["):
        host, sep, port = addr[1:].rpartition("]:")
        if not sep:
            raise RuntimeError(f"bad listen address {addr}")
        return host, int(port)
    host, sep, port = addr.rpartition(":")
    if not sep or host == "":
        raise RuntimeError(f"bad listen address {addr}")
    return host, int(port)


def connect_host(host):
    if host in {"0.0.0.0", "::"}:
        return "127.0.0.1"
    return host


def http_200(host, port):
    try:
        sock = socket.create_connection((connect_host(host), port), timeout=0.05)
    except OSError:
        return False
    try:
        sock.settimeout(0.05)
        head = (
            f"POST {QUERY_PATH} HTTP/1.1\r\n"
            f"Host: {host}:{port}\r\n"
            "Content-Type: application/json\r\n"
            f"Content-Length: {len(BODY)}\r\n"
            "Connection: close\r\n"
            "\r\n"
        ).encode("ascii")
        sock.sendall(head + BODY)
        data = b""
        while b"\r\n" not in data and len(data) < 256:
            chunk = sock.recv(128)
            if not chunk:
                break
            data += chunk
    except OSError:
        return False
    finally:
        sock.close()
    parts = data.split(b"\r\n", 1)[0].split()
    return len(parts) >= 2 and parts[1] == b"200"


def database_path(text):
    match = DB_RE.search(text)
    if not match:
        raise RuntimeError("stderr had no 'osd1 listening on ... database <path>' line")
    path = RAFT_SUFFIX.sub("", match.group(1).strip())
    if not path:
        raise RuntimeError("database path on stderr was empty")
    return path


def first_url(capture, proc, start):
    while True:
        text = capture.text()
        if "\n" in text:
            for line in text.splitlines():
                token = line.strip().split()
                if token:
                    return token[0]
        if proc.poll() is not None and capture.eof:
            raise RuntimeError(f"osd1 new exited {proc.returncode} before printing a URL\n{text}")
        if hang(start):
            raise RuntimeError("osd1 new did not print a URL")
        capture.ready.wait(0.001)


def wait_200(host, port, proc, start, err):
    while True:
        if http_200(host, port):
            return elapsed_ns(start)
        if proc.poll() is not None:
            raise RuntimeError(
                f"osd1 exited {proc.returncode} before SELECT 1 returned 200\n{err.text()}"
            )
        if hang(start):
            raise RuntimeError("SELECT 1 did not return HTTP 200")
        time.sleep(0.001)


def private_kb(pid):
    total = 0
    seen = 0
    with open(f"/proc/{pid}/smaps_rollup") as fh:
        for line in fh:
            if line.startswith("Private_Dirty:") or line.startswith("Private_Clean:"):
                total += int(line.split()[1])
                seen += 1
    if seen != 2:
        raise RuntimeError("smaps_rollup missing Private_Dirty or Private_Clean")
    return total


def report(failures):
    for message in failures:
        print(message, file=sys.stderr)
    return 1 if failures else 0


def main():
    failures = []
    # A pty keeps stdout line-buffered so the URL is visible before exit.
    master, slave = pty.openpty()
    try:
        tty.setraw(slave)
        start = time.perf_counter_ns()
        new_proc, new_err_fd = spawn([bin_path, "new"], filtered_env(), slave)
    finally:
        os.close(slave)
    new_out = Capture(master)
    new_err = Capture(new_err_fd)
    publish(new_proc.pid)
    try:
        url = first_url(new_out, new_proc, start)
        host, port = parse_url(url)
        new_ns = wait_200(host, port, new_proc, start, new_err)
    except Exception as error:
        print(f"new {elapsed_ns(start) / 1e9:.6f}", flush=True)
        print(str(error), file=sys.stderr)
        return 1
    print(f"new {new_ns / 1e9:.6f}", flush=True)
    if new_ns > BUDGET_NS:
        failures.append("new startup exceeded 0.100s")

    stop(new_proc)
    new_err.thread.join(timeout=1)
    try:
        db_path = database_path(new_err.text())
    except Exception as error:
        print(str(error), file=sys.stderr)
        return report(failures)

    resume_env = filtered_env()
    resume_env["OSD1_DB_PATH"] = db_path
    resume_env["OSD1_HTTP_ADDR"] = "127.0.0.1:0"
    start = time.perf_counter_ns()
    resume, resume_err_fd = spawn([bin_path], resume_env, subprocess.DEVNULL)
    resume_err = Capture(resume_err_fd)
    publish(resume.pid)
    memory_line = None
    try:
        while True:
            match = ADDR_RE.search(resume_err.text())
            if match:
                host, port = parse_addr(match.group(1))
                break
            if resume.poll() is not None and resume_err.eof:
                raise RuntimeError(
                    f"osd1 exited {resume.returncode} before listening\n{resume_err.text()}"
                )
            if hang(start):
                raise RuntimeError("osd1 did not print a listen address")
            resume_err.ready.wait(0.001)
        if port == 0:
            raise RuntimeError(f"listen address {host}:{port} has no bound port")
        # Sample before the probe so the query is not part of the footprint.
        if sys.platform.startswith("linux"):
            kb = private_kb(resume.pid)
            memory_line = f"{kb} kB"
            if kb > 3072:
                failures.append(f"private memory {kb} kB exceeds 3072 kB")
        else:
            memory_line = "memory check skipped: not linux"
        resume_ns = wait_200(host, port, resume, start, resume_err)
    except Exception as error:
        print(f"resume {elapsed_ns(start) / 1e9:.6f}", flush=True)
        if memory_line is not None:
            print(memory_line, flush=True)
        print(str(error), file=sys.stderr)
        return report(failures)
    print(f"resume {resume_ns / 1e9:.6f}", flush=True)
    print(memory_line, flush=True)
    if resume_ns > BUDGET_NS:
        failures.append("resume startup exceeded 0.100s")
    return report(failures)


code = 1
try:
    code = main()
finally:
    for proc in procs:
        stop(proc)
    with open(pid_file, "w") as fh:
        fh.write("")
sys.exit(code)
PY
