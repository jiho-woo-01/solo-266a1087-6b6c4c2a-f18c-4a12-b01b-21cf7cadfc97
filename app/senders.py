"""模拟编码源：用任意模拟 IPv4 源地址，向指定接入口连续试发编号包。

两种模式：
- 普通试发（video=False）：连续编号包，走转发器原直发路径。
- 模拟视频（video=True）：每 group_size 个包为一组，组内首包为关键帧
  （frame=key），其余为差分帧（frame=diff）；包内带 task=发送器编号，
  转发器侧的出口整形器按 task 各自独立判断（同源地址的两个试发也互不影响）。
"""
import ipaddress
import json
import socket
import threading

MIN_GROUP_SIZE = 2
MAX_GROUP_SIZE = 10000


class SenderManager:
    def __init__(self, switch):
        self.switch = switch
        self._lock = threading.Lock()
        self._senders = {}
        self._next_id = 1
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def create(self, src, ingress, interval_ms=500, count=0,
               video=False, group_size=0):
        # 任意模拟 IPv4 源地址；非法地址直接拒绝
        src = str(ipaddress.IPv4Address(str(src).strip()))
        if ingress not in self.switch.ingress:
            raise ValueError(f"未知接入口 {ingress!r}")
        interval_ms = int(interval_ms)
        count = int(count)
        video = bool(video)
        group_size = int(group_size)
        if not (10 <= interval_ms <= 600000):
            raise ValueError("间隔需在 10~600000 ms")
        if not (0 <= count <= 1000000):
            raise ValueError("数量需在 0~1000000（0=连续不停）")
        if video:
            if not (MIN_GROUP_SIZE <= group_size <= MAX_GROUP_SIZE):
                raise ValueError(
                    f"模拟视频每组包数需在 {MIN_GROUP_SIZE}~{MAX_GROUP_SIZE}")
            if count and count < group_size:
                raise ValueError("模拟视频目标数量至少要发满一组")
        with self._lock:
            sid = self._next_id
            self._next_id += 1
            rec = {"id": sid, "src": src, "ingress": ingress,
                   "interval_ms": interval_ms, "count": count,
                   "video": video, "group_size": (group_size if video else 0),
                   "sent": 0, "running": True, "stop": threading.Event()}
            self._senders[sid] = rec
        t = threading.Thread(target=self._loop, args=(rec,),
                             daemon=True, name=f"sender-{sid}")
        t.start()
        return sid

    def _loop(self, rec):
        addr = self.switch.ingress[rec["ingress"]]["addr"]
        seq = 0
        video = rec["video"]
        group_size = rec["group_size"]
        while not rec["stop"].is_set():
            if rec["count"] and seq >= rec["count"]:
                break
            seq += 1
            msg = {"type": "data", "src": rec["src"],
                   "group": self.switch.group, "seq": seq,
                   "task": rec["id"]}
            if video:
                # 每组首包关键帧，其余差分帧；组号从 1 起
                vgroup = (seq - 1) // group_size + 1
                frame = "key" if (seq - 1) % group_size == 0 else "diff"
                msg.update({"video": True, "frame": frame,
                            "vgroup": vgroup, "group_size": group_size})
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
                     "video": r["video"], "group_size": r["group_size"],
                     "sent": r["sent"], "running": r["running"]}
                    for r in sorted(self._senders.values(), key=lambda r: r["id"])]
