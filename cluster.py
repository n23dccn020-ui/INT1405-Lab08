"""Proxy quản lý tiến trình con, không dùng snapshot Replica để đọc/ghi hay đồng bộ."""
import os
import socket
import subprocess
import sys
import time
from contextlib import ExitStack
from uuid import uuid4

from protocol import ROOT, HOST, NODES, ERRORS, rpc, persist, require


def ports():
    with ExitStack() as stack:
        socks = [stack.enter_context(socket.socket()) for _ in NODES]
        for s in socks:
            s.bind((HOST, 0))
        return [s.getsockname()[1] for s in socks]


class Cluster:
    def __init__(self, home, manual=False):
        self.home = home.resolve()
        require(self.home.is_relative_to(ROOT) and self.home != ROOT)
        self.manual = self.enabled = manual
        self.cfg = dict(session=uuid4().hex, ports=ports(), owner=os.getpid())
        self.procs = {}

    def __enter__(self):
        self.home.mkdir(parents=True, exist_ok=True)
        persist(self.home / "session.json", self.cfg)
        try:
            for i in NODES:
                self.start(i)
            return self
        except BaseException:
            self.close()
            raise

    def online(self, i):
        return i in self.procs and self.procs[i].poll() is None

    def start(self, i):
        require(i in NODES and not self.online(i), "Sai ID hoặc Replica đang chạy")
        opts = dict(stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
        if self.manual and os.name == "nt":
            opts = dict(creationflags=subprocess.CREATE_NEW_CONSOLE)
        p = subprocess.Popen([sys.executable, "-X", "utf8", "-u", "replica.py",
                              str(self.home), str(i), str(int(self.enabled))], cwd=ROOT, **opts)
        self.procs[i] = p
        deadline = time.monotonic() + 10
        time.sleep(.13)
        while self.online(i) and time.monotonic() < deadline:
            try:
                if rpc(self.cfg, i, "STATUS")["pid"] == p.pid:
                    return p.pid
            except ERRORS:
                time.sleep(.05)
        if self.online(i):
            self.crash(i)
        raise RuntimeError(f"Không mở được S{i}, kiểm tra snapshot và cổng TCP")

    def crash(self, i):
        require(self.online(i), "Replica không chạy")
        p = self.procs[i]
        p.kill()
        p.wait(timeout=5)
        return p.pid

    def enable(self):
        self.enabled = True
        for i in NODES:
            if self.online(i):
                rpc(self.cfg, i, "ENABLE")

    def states(self):
        out = {}
        for i in NODES:
            try:
                out[i] = rpc(self.cfg, i, "STATUS") if self.online(i) else None
            except ERRORS:
                out[i] = None
        return out

    def history(self):
        lines = []
        for path in self.home.glob("S*.log"):
            lines.extend(s for s in path.read_text(encoding="utf8", errors="replace").splitlines()
                         if "GOSSIP" in s)
        return sorted(lines)

    def close(self):
        for i in self.procs:
            if self.online(i):
                try:
                    rpc(self.cfg, i, "STOP")
                except ERRORS:
                    pass
        for p in self.procs.values():
            try:
                p.wait(timeout=3)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()

    def __exit__(self, *_):
        self.close()
