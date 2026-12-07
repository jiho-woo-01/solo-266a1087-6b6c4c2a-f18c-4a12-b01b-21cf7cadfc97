"""模拟编码源：用任意模拟 IPv4 源地址，向指定接入口连续试发编号包。"""
import ipaddress
import json
import socket
import threading


class SenderManager:
    def __init__(self, switch):
        self.switch = switch
        self._lock = threading.Lock()
        self._senders = {}
        self._next_id = 1
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def create(self, src, ingress, interval_ms=500, count=0):
        # 任意模拟 IPv4 源地址；非法地址直接拒绝
        src = str(ipaddress.IPv4Address(str(src).strip()))
        if ingress not in self.switch.ingress:
            raise ValueError(f"未知接入口 {ingress!r}")
        interval_ms = int(interval_ms)
        count = int(count)
        if not (10 <= interval_ms <= 600000):
            raise ValueError("间隔需在 10~600000 ms")
        if not (0 <= count <= 1000000):
            raise ValueError("数量需在 0~1000000（0=连续不停）")
        with self._lock:
            sid = self._next_id
            self._next_id += 1
            rec = {"id": sid, "src": src, "ingress": ingress,
                   "interval_ms": interval_ms, "count": count,
                   "sent": 0, "running": True, "stop": threading.Event()}
            self._senders[sid] = rec
        t = threading.Thread(target=self._loop, args=(rec,),
                             daemon=True, name=f"sender-{sid}")
        t.start()
        return sid

    def _loop(self, rec):
        addr = self.switch.ingress[rec["ingress"]]["addr"]
        seq = 0
        while not rec["stop"].is_set():
            if rec["count"] and seq >= rec["count"]:
                break
            seq += 1
            msg = {"type": "data", "src": rec["src"],
                   "group": self.switch.group, "seq": seq}
            try:
                self._sock.sendto(json.dumps(msg).encode(), addr)
            except OSError:
                pass
            with self._lock:
                rec["sent"] = seq
            rec["stop"].wait(rec["interval_ms"] / 1000.0)
        with self._lock:
            rec["running"] = False

    def stop(self, sid):
        with self._lock:
            rec = self._senders.get(int(sid))
            if rec is not None:
                rec["stop"].set()
        return rec is not None

    def state(self):
        with self._lock:
            return [{"id": r["id"], "src": r["src"], "ingress": r["ingress"],
                     "interval_ms": r["interval_ms"], "count": r["count"],
                     "sent": r["sent"], "running": r["running"]}
                    for r in sorted(self._senders.values(), key=lambda r: r["id"])]
