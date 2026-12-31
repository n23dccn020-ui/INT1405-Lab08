"""Thực nghiệm độc lập, chỉ dùng RPC để tác động tới dữ liệu."""
import os
import time
from uuid import uuid4

from cluster import Cluster
from proxy import Proxy, QuorumError
from protocol import ROOT, NODES, require, short, rpc

NAMES = ("01-write", "02-read", "03-invalid", "04-gossip", "05-delete",
         "06-tombstone", "07-recovery", "08-quorum")
KEY = "user1"


def values(group):
    states = group.states()
    require(all(states.values()), "Có Replica mất kết nối")
    return [s["data"].get(KEY) for s in states.values()]


def display(rows):
    return " | ".join(f"S{i}: {short(r)}" for i, r in enumerate(rows, 1))


def converge(group, target, log):
    start = time.monotonic()
    offset = len(group.history())
    group.enable()
    while time.monotonic() - start < 40:
        rows = values(group)
        if rows == [target] * 5:
            events = group.history()[offset:]
            for event in events:
                log(event)
            require(events, "Chưa có bằng chứng Gossip")
            log(display(rows))
            log(f"[GOSSIP] Hội tụ 5/5 sau {time.monotonic()-start:.2f} s kể từ khi bật")
            return
        time.sleep(.18)
    raise TimeoutError("Gossip chưa hội tụ trong thời gian quan sát")


def experiment(n, group, log):
    p = Proxy(group, log)
    states = group.states()
    pids = [os.getpid()] + [s["pid"] for s in states.values()]
    require(len(set(pids)) == 6)
    log(f"PID Proxy, S1..S5 = {pids} | NR={p.nr}, NW={p.nw}")
    if n == 3:
        for pair in [(2, 3), (4, 2), (0, 5), (6, 3)]:
            try:
                p.configure(*pair)
            except ValueError as exc:
                log(f"[REJECT] NR,NW={pair} | {exc}")
            else:
                raise AssertionError(pair)
        require((p.nr, p.nw) == (3, 3))
        log(f"Cấu hình giữ nguyên NR={p.nr}, NW={p.nw}")
        return
    if n == 8:
        for i in (3, 4, 5):
            log(f"[CRASH] S{i} PID {group.crash(i)}")
        for name, op in [("READ", lambda: p.read(KEY)), ("WRITE", lambda: p.write(KEY, "Bob"))]:
            try:
                op()
            except QuorumError as exc:
                log(f"[{name}] FAIL đúng dự kiến | {exc}")
            else:
                raise AssertionError(name)
        require(all(not rpc(group.cfg, i, "STATUS")["data"] for i in (1, 2)))
        return

    # Chỉ trì hoãn lượt Gossip đầu để lấy mẫu stale, không sửa snapshot.
    if n in (5, 6, 7):
        p.configure(3, 5)
    bob = p.write(KEY, "Bob")
    require(bob["version_number"] == 1)
    rows = values(group)
    log(display(rows))
    require(rows == [bob] * p.nw + [None] * (5 - p.nw))
    if n == 2:
        require(p.read(KEY, (4, 5, 2, 1, 3)) == bob)
        newer = p.write(KEY, "Alice", order=(3, 4, 5, 1, 2))
        require(newer["version_number"] == 2)
        log(display(values(group)))
        require(p.read(KEY) == newer)
    elif n == 4:
        converge(group, bob, log)
    elif n in (5, 6, 7):
        p.configure(3, 3)
        if n == 7:
            old = group.crash(5)
            log(f"[CRASH] S5 PID {old} dừng trước DELETE")
        tomb = p.delete(KEY)
        require(tomb == dict(value=None, version_number=2, is_tombstone=True))
        if n == 7:
            pid = group.start(5)
            require(pid != old)
            log(f"[RECOVERY] S5 PID mới {pid} | snapshot: {short(values(group)[4])}")
        rows = values(group)
        require(rows == [tomb]*3 + [bob]*2)
        log(display(rows))
        require(p.read(KEY, (5, 4, 1, 2, 3)) is None)
        if n in (6, 7):
            converge(group, tomb, log)
            require(p.read(KEY, (5, 4, 3, 2, 1)) is None)


def run(number=0, out=None, emit=print):
    require(number in range(9))
    out = out or ROOT / "runtime" / ("demo-" + uuid4().hex)
    for n in ([number] if number else range(1, 9)):
        name = NAMES[n-1]
        home = out / name
        home.mkdir(parents=True, exist_ok=False)
        with (home / "trace.txt").open("w", encoding="utf8") as f:
            def log(text):
                print(text, file=f, flush=True)
                emit(text)
            log(f"INT1405 | Lab08 | {name}")
            try:
                with Cluster(home) as g:
                    experiment(n, g, log)
            except Exception as exc:
                log(f"[FAIL] {exc}")
                raise
            log(f"[PASS] {name}")
    emit(f"Thư mục kết quả: {out}")


if __name__ == "__main__":
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("number", nargs="?", type=int, default=0)
    run(parser.parse_args().number)
