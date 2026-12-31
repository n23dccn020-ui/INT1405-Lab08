"""Một Proxy duy nhất tuần tự hóa ghi. Không chuyển tiếp Gossip."""
import threading
from concurrent.futures import ThreadPoolExecutor

from protocol import (NODES, ERRORS, rpc, key_ok, validate, version, short,
                      require, persist, load)


class QuorumError(RuntimeError):
    pass


def quorum(nr, nw):
    require(type(nr) is int and type(nw) is int and 1 <= nr <= 5 and 1 <= nw <= 5,
            "NR và NW phải là số nguyên từ 1 đến 5")
    require(nr + nw > 5 and 2 * nw > 5, "Cần NR + NW > 5 và 2 × NW > 5")
    return nr, nw


class Proxy:
    def __init__(self, group, log=print):
        self.group, self.log = group, log
        self.nr, self.nw = 3, 3
        self.lock = threading.RLock()
        self.file = group.home / "versions.json"
        self.issued = load(self.file)

    def configure(self, nr, nw):
        with self.lock:
            self.nr, self.nw = quorum(nr, nw)

    def collect(self, op, count, key, order, row=None):
        # Hỏi đúng số cần thiết, thay thế từng phản hồi lỗi bằng Replica kế tiếp.
        queue = list(order)
        require(all(type(i) is int for i in queue) and sorted(queue) == list(NODES))
        good = {}
        with ThreadPoolExecutor(5) as pool:
            while queue and len(good) < count:
                batch, queue = queue[:count-len(good)], queue[count-len(good):]
                tasks = {i: pool.submit(rpc, self.group.cfg, i, op, key=key, row=row)
                         for i in batch}
                for i, task in tasks.items():
                    try:
                        got = task.result()
                        if got is not None:
                            validate(got)
                        require(op != "PUT" or got == row, "ACK sai phiên bản")
                        good[i] = got
                    except ERRORS as exc:
                        self.log(f"[{op}] S{i} | {type(exc).__name__}: {exc}")
        self.log(f"[{op}] {key} | " + " | ".join(f"S{i}: {short(r)}" for i, r in good.items())
                 + f" | {len(good)}/{count}")
        if len(good) < count:
            raise QuorumError(f"{op} thiếu quorum {len(good)}/{count}" +
                              (" | có thể đã ghi một phần" if op == "PUT" else ""))
        return good

    def read(self, key, order=NODES):
        key_ok(key)
        with self.lock:
            rows = self.collect("GET", self.nr, key, order)
            best = max(rows.values(), key=version)
            # Sau đổi cấu hình, NR mới có thể không giao tập ghi trước đó.
            # Ba phản hồi giao mọi NW hợp lệ của N=5, kể cả cấu hình cũ.
            if self.nr < 3 and version(best) < self.issued.get(key, 0):
                self.log("[READ] Phiên bản thấp hơn số đã cấp, kiểm tra lại với 3 Replica")
                rows = self.collect("GET", 3, key, order)
                best = max(rows.values(), key=version)
            found = best is not None and not best["is_tombstone"]
            self.log(f"[READ] {key} -> {short(best)}" + ("" if found else " | KEY NOT FOUND"))
            return best if found else None

    def write(self, key, value, delete=False, order=NODES):
        key_ok(key)
        with self.lock:
            row = validate(dict(value=value, version_number=1, is_tombstone=delete))
            # NW giao mọi tập ghi hợp lệ. Dò trước để tránh ghi khi đã thiếu quorum.
            candidates = self.collect("GET", self.nw, key, order)
            last = max(self.issued.get(key, 0), *map(version, candidates.values()))
            row["version_number"] = last + 1
            # Giữ số đã cấp cả khi mất ACK, không dùng lại cho một giá trị khác.
            persist(self.file, {**self.issued, key: last + 1})
            self.issued[key] = last + 1
            preferred = tuple(candidates) + tuple(i for i in order if i not in candidates)
            self.collect("PUT", self.nw, key, preferred, row)
            self.log(f"[{'DELETE' if delete else 'WRITE'}] {key} -> {short(row)} | ACK đủ NW={self.nw}")
            return row

    def delete(self, key):
        return self.write(key, None, True)
