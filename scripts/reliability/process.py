"""Own child processes and synchronize on observed checkpoints, not timing sleeps."""

from __future__ import annotations

import fcntl
import json
import os
import selectors
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[2]


def require_lock_held(lake: Path) -> None:
    """Probe while exactly one known publisher is paused; do not repair its lock."""
    with (lake / ".publisher.lock").open("a") as stream:
        try:
            fcntl.flock(stream.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            return
    raise AssertionError("Publisher released its lock before completing the transaction")


class Worker:
    def __init__(self, directory: Path, config: dict[str, Any], timeout: float = 30) -> None:
        directory.mkdir(parents=True, exist_ok=False)
        self.directory, self.timeout = directory, timeout
        self.result_path = directory / "result.json"
        config = {**config, "result": str(self.result_path.resolve())}
        path = directory / "config.json"
        path.write_text(json.dumps(config))
        self.error_path = directory / "stderr.txt"
        self.stderr = self.error_path.open("wb")
        try:
            self.process = subprocess.Popen(
                [sys.executable, "-u", "-m", "scripts.reliability.worker", str(path.resolve())],
                cwd=ROOT,
                env={**os.environ, "OMP_NUM_THREADS": "1", "OPENBLAS_NUM_THREADS": "1"},
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=self.stderr,
            )
        except BaseException:
            self.stderr.close()
            raise
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)
        self.buffer = b""

    def __enter__(self) -> Worker:
        return self

    def __exit__(self, *_: Any) -> None:
        # Also reap children after assertion failures/timeouts; never leave a
        # blocked lock holder or reader running in the reviewer/CI environment.
        try:
            if self.process.poll() is None:
                self.process.kill()
            self.process.wait(timeout=5)
        finally:
            self.selector.close()
            if self.process.stdin:
                self.process.stdin.close()
            if self.process.stdout:
                self.process.stdout.close()
            self.stderr.close()

    def send(self, command: str = "continue") -> None:
        if not self.process.stdin:
            raise AssertionError("Worker stdin unavailable")
        self.process.stdin.write((command + "\n").encode())
        self.process.stdin.flush()

    def wait(self, event: str, **fields: Any) -> dict[str, Any]:
        deadline = time.monotonic() + self.timeout
        while True:
            while b"\n" in self.buffer:
                line, self.buffer = self.buffer.split(b"\n", 1)
                message = json.loads(line)
                if message["event"] == "error":
                    raise AssertionError(f"Worker failed: {message}; {self._errors()}")
                if message["event"] == event and all(
                    message.get(k) == v for k, v in fields.items()
                ):
                    return message
                if message["event"] == "finished":
                    raise AssertionError(f"Worker finished before {event}: {fields}")
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not self.selector.select(remaining):
                raise AssertionError(f"Timed out waiting for {event}: {fields}; {self._errors()}")
            assert self.process.stdout
            data = os.read(self.process.stdout.fileno(), 65536)
            if not data:
                raise AssertionError(f"Worker exited before {event}: {fields}; {self._errors()}")
            self.buffer += data

    def finish(self) -> dict[str, Any]:
        self.wait("finished")
        code = self.process.wait(timeout=self.timeout)
        if code != 0:
            raise AssertionError(f"Worker exit {code}: {self._errors()}")
        return json.loads(self.result_path.read_text())

    def kill(self) -> float:
        if self.process.poll() is not None:
            raise AssertionError("Worker exited before SIGKILL could be delivered")
        began = time.monotonic()
        self.process.kill()
        code = self.process.wait(timeout=self.timeout)
        if code != -signal.SIGKILL:
            raise AssertionError(f"Expected SIGKILL exit, observed {code}")
        return time.monotonic() - began

    def _errors(self) -> str:
        return self.error_path.read_text(errors="replace")[-3000:]
