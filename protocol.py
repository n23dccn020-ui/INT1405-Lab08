"""TCP localhost, JSON UTF-8 với header độ dài 4 byte theo thứ tự mạng."""
import json
import os
import socket
import struct
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parent
HOST = "127.0.0.1"
NODES = (1, 2, 3, 4, 5)
LIMIT = 4 * 1024 * 1024
ERRORS = (OSError, ValueError, KeyError, TypeError, EOFError, RecursionError)


def require(ok, message="Dữ liệu không hợp lệ"):
    if not ok:
        raise ValueError(message)


def key_ok(key):
    require(isinstance(key, str) and key.strip() and key.isprintable() and len(key) <= 100,
            "Key phải có 1–100 ký tự, không được để trống")


def validate(row):
    require(isinstance(row, dict) and set(row) == {"value", "version_number", "is_tombstone"})
    require(type(row["version_number"]) is int and row["version_number"] > 0)
    require(type(row["is_tombstone"]) is bool)
    value = row["value"]
    if row["is_tombstone"]:
        require(value is None)
    else:
        require(isinstance(value, str) and value.strip() and value.isprintable()
                and len(value) <= 1000, "Value phải có 1–1000 ký tự")
    return row


def version(row):
    return 0 if row is None else row["version_number"]


def short(row):
    if row is None:
        return "MISSING"
    value = "TOMBSTONE" if row["is_tombstone"] else repr(row["value"])
    return f"{value} v{version(row)}"


def frame(obj):
    data = json.dumps(obj, ensure_ascii=False, allow_nan=False).encode()
    require(0 < len(data) <= LIMIT, "Frame vượt giới hạn")
    return struct.pack("!I", len(data)) + data


def exact(sock, count):
    out = bytearray()
    while len(out) < count:
        chunk = sock.recv(count - len(out))
        if not chunk:
            raise EOFError("Mất kết nối")
        out.extend(chunk)
    return out


def receive(sock):
    size, = struct.unpack("!I", exact(sock, 4))
    require(0 < size <= LIMIT)
    obj = json.loads(exact(sock, size).decode())
    require(isinstance(obj, dict))
    return obj


def rpc(cfg, node, op, **payload):
    rid = uuid4().hex
    with socket.create_connection((HOST, cfg["ports"][node-1]), timeout=1.0) as sock:
        sock.sendall(frame(dict(session=cfg["session"], target=node, rid=rid, op=op, **payload)))
        reply = receive(sock)
    require(reply["rid"] == rid and reply["source"] == node and reply["session"] == cfg["session"])
    require(reply["ok"] is True, reply.get("error", "Lỗi phản hồi"))
    return reply["result"]


def persist(path, obj):
    # Thay nguyên tệp sau khi ghi xong. Khi crash, bỏ qua tệp .tmp dang dở.
    tmp = path.with_suffix(".tmp")
    with tmp.open("wb") as f:
        f.write(json.dumps(obj, ensure_ascii=False).encode())
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp, path)


def load(path):
    return json.loads(path.read_text(encoding="utf8")) if path.exists() else {}
