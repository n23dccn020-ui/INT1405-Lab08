"""Mỗi Replica sở hữu một snapshot, TCP server và Gossip Thread riêng."""
import os
import random
import socketserver
import sys
import threading
from datetime import datetime
from pathlib import Path

from protocol import (HOST, NODES, ERRORS, require, validate, key_ok, version,
                      short, receive, frame, rpc, load, persist)


def merged(local, remote):
    """Không thay đổi tại chỗ. Kiểm tra toàn bộ thông điệp trước khi ghi."""
    require(isinstance(remote, dict))
    result = local.copy()
    for key, row in remote.items():
        key_ok(key)
        old = local.get(key)
        validate(row)
        if version(row) > version(old):
            result[key] = row
        elif version(row) == version(old):
            require(row == old, "Xung đột cùng version")
    return result


def summary(data):
    return ", ".join(f"{k}={short(v)}" for k, v in data.items()) or "MISSING"


class Replica:
    def __init__(self, home, cfg, node, active):
        self.node, self.cfg = node, cfg
        self.file = home / f"S{node}.json"
        self.history = home / f"S{node}.log"
        self.lock = threading.RLock()
        self.data = merged({}, load(self.file))
        self.active = threading.Event()
        self.stop = threading.Event()
        if active:
            self.active.set()

    def log(self, text):
        with self.lock:
            stamp = datetime.now().isoformat(timespec="milliseconds")
            line = f"[{stamp}][S{self.node}] {text}"
            with self.history.open("a", encoding="utf8") as f:
                print(line, file=f)
            print(line, flush=True)

    def apply(self, remote, source):
        with self.lock:
            before = self.data
            after = merged(before, remote)
            if before != after:
                persist(self.file, after)
                self.data = after
            self.log(f"{source} | trước: {summary(before)} -> sau: {summary(after)}")
            return after

    def exchange(self, peer):
        # Không giữ khóa khi chờ TCP. Merge lại với trạng thái mới nhất khi nhận pull.
        with self.lock:
            outgoing = self.data
        incoming = rpc(self.cfg, peer, "SYNC", peer=self.node, data=outgoing)
        self.apply(incoming, f"GOSSIP PULL <- S{peer}")

    def gossip(self):
        others = [i for i in NODES if i != self.node]
        while not self.stop.wait(2):
            if self.active.is_set():
                peer = random.choice(others)
                try:
                    self.exchange(peer)
                except ERRORS as exc:
                    self.log(f"GOSSIP S{peer} không đồng bộ được | {exc}")

    def handle(self, msg):
        op = msg["op"]
        if op == "STATUS":
            with self.lock:
                return dict(pid=os.getpid(), data=self.data, active=self.active.is_set())
        if op == "ENABLE":
            self.active.set()
            return True
        if op == "STOP":
            self.stop.set()
            return True
        if op == "SYNC":
            peer = msg["peer"]
            require(type(peer) is int and peer in NODES and peer != self.node)
            return self.apply(msg["data"], f"GOSSIP PUSH <- S{peer}")
        key = msg["key"]
        key_ok(key)
        if op == "GET":
            with self.lock:
                return self.data.get(key)
        require(op == "PUT", "Lệnh không hợp lệ")
        row = msg["row"]
        return self.apply({key: row}, "PUT")[key]


class ReplicaServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = os.name == "posix"


class Handler(socketserver.BaseRequestHandler):
    def handle(self):
        sock, node = self.request, self.server.replica
        sock.settimeout(2)
        reply = dict(source=node.node, session=node.cfg["session"], rid=None)
        try:
            msg = receive(sock)
            require(msg["session"] == node.cfg["session"] and msg["target"] == node.node)
            reply["rid"] = msg["rid"]
            reply.update(ok=True, result=node.handle(msg))
            packet = frame(reply)
        except ERRORS as exc:
            packet = frame(dict(reply, ok=False, error=str(exc)))
        try:
            sock.sendall(packet)
        except OSError:
            pass


def watch_parent(node):
    # Khi đóng hẳn Terminal Proxy, Windows báo hiệu trên handle của PID gốc.
    import ctypes
    kernel = ctypes.windll.kernel32
    kernel.OpenProcess.restype = ctypes.c_void_p
    handle = kernel.OpenProcess(0x00100000, False, node.cfg["owner"])
    if not handle:
        node.stop.set()
        return
    try:
        kernel.WaitForSingleObject(ctypes.c_void_p(handle), -1)
        node.stop.set()
    finally:
        kernel.CloseHandle(ctypes.c_void_p(handle))


def main():
    home, index, enabled = sys.argv[1:]
    home = Path(home)
    node = Replica(home, load(home / "session.json"), int(index), enabled == "1")
    with ReplicaServer((HOST, node.cfg["ports"][node.node-1]), Handler) as server:
        server.replica = node
        if os.name == "nt":
            threading.Thread(target=watch_parent, args=(node,), daemon=True).start()
        server.timeout = .2
        node.log(f"PID {os.getpid()} | TCP {server.server_address} | {summary(node.data)}")
        worker = threading.Thread(target=node.gossip, name="Gossip")
        worker.start()
        try:
            while not node.stop.is_set():
                server.handle_request()
        finally:
            node.stop.set()
            worker.join()


if __name__ == "__main__":
    main()
