import os
import socket
import struct
import tempfile
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from cluster import Cluster
from protocol import ROOT, LIMIT, key_ok, validate, version, frame, receive, rpc
from proxy import Proxy, quorum, QuorumError
from replica import merged


def quiet(_):
    pass


def rec(value, v):
    return dict(value=value, version_number=v, is_tombstone=value is None)


def wait_for(probe):
    end = time.monotonic() + 40
    while not probe():
        if time.monotonic() > end:
            raise TimeoutError("Chưa hội tụ")
        time.sleep(.2)


class Algorithm(unittest.TestCase):
    def test_01(self):
        """Cấu hình hợp lệ."""
        for q in [(3,3),(1,5),(5,3),(2,4)]:
            self.assertEqual(quorum(*q), q)

    def test_02(self):
        """Biên quorum."""
        for q in [(2,3),(4,2),(0,5),(6,3),(True,5),(3.0,4)]:
            self.assertRaises(ValueError, quorum, *q)

    def test_03(self):
        """Bản ghi lỗi."""
        for row in [{},rec("",1),rec("a",-1),rec("a",True),dict(rec("a",2),is_tombstone=True)]:
            self.assertRaises(ValueError,validate,row)

    def test_04(self):
        """Key lỗi."""
        for k in ["","  ",1,"a"*101,"\n"]:
            self.assertRaises(ValueError,key_ok,k)

    def test_05(self):
        """Merge từng key."""
        a,b={"a":rec("x",2)},{"b":rec("y",1),"a":rec("y",1)}
        self.assertEqual(merged(a,b),merged(b,a))
        self.assertEqual(merged(a,b)["a"],a["a"])

    def test_06(self):
        """Bản cũ sau DELETE."""
        t={"a":rec(None,2)}
        self.assertEqual(merged(t,{"a":rec("x",1)}),t)
        self.assertEqual(merged(t,t),t)

    def test_07(self):
        """Cùng version khác value."""
        self.assertRaises(ValueError,merged,{"k":rec("a",1)},{"k":rec("b",1)})

    def test_08(self):
        """TCP phân mảnh."""
        a,b=socket.socketpair()
        with a,b:
            data=frame({"a":"Hiệu"})
            a.sendall(data[:2])
            a.sendall(data[2:]+data[:6])
            a.close()
            self.assertEqual(receive(b),{"a":"Hiệu"})
            self.assertRaises(EOFError,receive,b)

    def test_09(self):
        """Kích thước frame."""
        a,b=socket.socketpair()
        with a,b:
            a.sendall(struct.pack("!I",LIMIT+1))
            self.assertRaises(ValueError,receive,b)

    def test_10(self):
        """Timeout."""
        a,b=socket.socketpair()
        with a,b:
            b.settimeout(.05)
            self.assertRaises(TimeoutError,receive,b)


class Servers(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(dir=ROOT, prefix=".tmp-test-")
        cls.addClassCleanup(tmp.cleanup)
        cls.group = Cluster(Path(tmp.name))
        cls.group.__enter__()
        cls.addClassCleanup(cls.group.close)

    def test_11(self):
        """Sáu tiến trình."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        self.assertEqual(len({os.getpid(),*(s["pid"] for s in g.states().values())}),6)

    def test_12(self):
        """Socket và phiên."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        self.assertRaises(ValueError,rpc,dict(g.cfg,session="bad"),1,"STATUS")
        self.assertRaises(ValueError,rpc,g.cfg,1,"BAD",key=k)
        self.assertRaises(ValueError,rpc,g.cfg,1,"PUT",key=k,row={})

    def test_13(self):
        """Ghi mặc định."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        r=p.write(k,"Bob")
        self.assertEqual([s["data"].get(k) for s in g.states().values()],[r,r,r,None,None])

    def test_14(self):
        """Đọc khác version."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        p.write(k,"Bob")
        r=p.write(k,"An",order=(3,4,5,1,2))
        self.assertEqual(p.read(k),r)

    def test_15(self):
        """Xóa và ghi lại."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        p.configure(3,5)
        p.write(k,"Bob")
        p.configure(3,3)
        self.assertEqual(p.delete(k),rec(None,2))
        self.assertIsNone(p.read(k,(5,4,3,2,1)))
        self.assertEqual(p.write(k,"An"),rec("An",3))

    def test_16(self):
        """Version theo key."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        p.write(k,"a")
        self.assertEqual(p.write(k+"b","b"),rec("b",1))
        self.assertEqual(Proxy(g,quiet).write(k,"c"),rec("c",2))

    def test_17(self):
        """NW khác NR."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        p.configure(1,5)
        self.assertEqual(p.write(k,"x"),p.read(k,(5,1,2,3,4)))

    def test_18(self):
        """Fallback."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        g.crash(1)
        try:
            self.assertEqual(p.write(k,"x"),p.read(k))
        finally:
            g.start(1)

    def test_19(self):
        """Thiếu quorum."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        for i in [3,4,5]:
            g.crash(i)
        try:
            self.assertRaises(QuorumError,p.write,k,"x")
            self.assertRaises(QuorumError,p.read,k)
            self.assertNotIn(k,g.states()[1]["data"])
        finally:
            for i in [3,4,5]:
                g.start(i)

    def test_20(self):
        """Ghi đồng thời."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        with ThreadPoolExecutor(4) as pool:
            rows=list(pool.map(lambda i:p.write(k,str(i)),range(6)))
        self.assertEqual(sorted(map(version,rows)),list(range(1,7)))

    def test_21(self):
        """Khởi động lại."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        r=p.delete(k)
        self.assertNotEqual(g.crash(2),g.start(2))
        self.assertEqual(g.states()[2]["data"][k],r)


    def test_24(self):
        """Giảm NR sau DELETE không làm lộ bản cũ trên S5."""
        p = Proxy(self.group, quiet)
        p.configure(3, 5)
        p.write("changed", "Bob")
        p.configure(3, 3)
        p.delete("changed")
        p.configure(1, 5)
        self.assertIsNone(p.read("changed", (5, 4, 3, 2, 1)))


class Gossip(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory(dir=ROOT, prefix=".tmp-test-")
        self.addCleanup(tmp.cleanup)
        self.group = Cluster(Path(tmp.name))
        self.group.__enter__()
        self.addCleanup(self.group.close)

    def test_22(self):
        """Gossip hai chiều."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        p.write(k,"x")
        p.write(k+"b","y",order=(3,4,5,1,2))
        g.enable()
        wait_for(lambda:all(k in s["data"] and k+"b" in s["data"] for s in g.states().values()))
        for direction in ["PUSH","PULL"]:
            wait_for(lambda: any(direction in line for line in g.history()))

    def test_23(self):
        """Offline và Tombstone."""
        g = self.group
        p = Proxy(g, quiet)
        k = self.id().split(".")[-1]
        p.configure(3,5)
        p.write(k,"Bob")
        g.crash(5)
        p.configure(3,3)
        r=p.delete(k)
        g.start(5)
        self.assertEqual(g.states()[5]["data"][k], rec("Bob", 1))
        g.enable()
        wait_for(lambda:all(s["data"].get(k)==r for s in g.states().values()))
        time.sleep(2.2)
        self.assertIsNone(p.read(k))
        self.assertTrue(all(s["data"][k]==r for s in g.states().values()))
