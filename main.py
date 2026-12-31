"""Menu của Client Proxy. Phiên thủ công và các lượt tự động tách dữ liệu."""
import os
from uuid import uuid4

from cluster import Cluster
from protocol import ROOT, ERRORS, require
from proxy import Proxy
from replica import summary
from scenarios import run

MENU = """
====================================================================
       INT1405  |  DISTRIBUTED GOSSIP & QUORUM KV STORE
====================================================================
 1. Cấu hình Quorum                7. Lịch sử Gossip
 2. WRITE                          8. Crash Replica
 3. READ                           9. Recovery Replica
 4. DELETE                        10. Kịch bản tự động
 5. Trạng thái 5 Replica          11. Reset có xác nhận
 6. Dữ liệu và version             0. Dừng hệ thống
"""


def show(g, p):
    print(f"Proxy PID {os.getpid()} | N=5 NR={p.nr} NW={p.nw}")
    for i, s in g.states().items():
        info = (f"PID {s['pid']:6} | TCP {g.cfg['ports'][i-1]:5} | {summary(s['data'])}"
                if s else "OFFLINE")
        print(f"S{i} | {info}")


def menu(g):
    p = Proxy(g)
    show(g, p)
    while True:
        print(MENU)
        try:
            choice = int(input("Chọn chức năng: "))
            if choice == 0:
                return False
            if choice == 1:
                p.configure(int(input("NR: ")), int(input("NW: ")))
                show(g, p)
            elif choice == 2:
                p.write(input("Key: "), input("Value: "))
            elif choice == 3:
                p.read(input("Key: "))
            elif choice == 4:
                p.delete(input("Key: "))
            elif choice in (5, 6):
                show(g, p)
            elif choice == 7:
                print("\n".join(g.history()[-20:]) or "Chưa có lượt Gossip")
            elif choice in (8, 9):
                i = int(input("Replica (1–5): "))
                require(1 <= i <= 5)
                if choice == 8:
                    print(f"[CRASH] S{i} PID {g.crash(i)} đã dừng")
                else:
                    print(f"[RECOVERY] S{i} PID mới {g.start(i)}")
                show(g, p)
            elif choice == 10:
                run(int(input("Kịch bản 1–8, 0 chạy tất cả: ")))
            elif choice == 11:
                if input("Lưu trữ phiên và làm trống dữ liệu? Nhập RESET: ") == "RESET":
                    return True
            else:
                print("Lựa chọn không hợp lệ")
        except ERRORS + (RuntimeError,) as exc:
            if isinstance(exc, EOFError):
                raise
            print("[ERROR]", exc)


def main():
    import msvcrt
    base = ROOT / "runtime"
    base.mkdir(exist_ok=True)
    # Chỉ một Proxy thủ công có quyền ghi cùng bộ snapshot.
    with (base / "manual.lock").open("wb") as lock:
        try:
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        except OSError:
            print("Phiên thủ công đang chạy.")
            return
        home = base / "manual"
        while True:
            with Cluster(home, manual=True) as g:
                if not menu(g):
                    break
            home.rename(base / ("archive-" + uuid4().hex))


if __name__ == "__main__":
    try:
        main()
    except (KeyboardInterrupt, EOFError):
        print("Đã dừng phiên.")
