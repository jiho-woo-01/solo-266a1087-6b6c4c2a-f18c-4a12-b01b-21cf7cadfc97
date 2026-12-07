"""出口整形队列（当前仅 P1 挂接）：针对模拟视频试发流量做发包节拍与队满管理。

语义（对应联调需求）：
- 仅“模拟视频”试发包、且按原订阅决策选中本出口的包才进入本队列；
  普通试发与 P2 走转发器原直发路径，不经过这里。
- 每个试发任务（sender id，即包内 task 字段）各自独立判断，即使两个任务
  使用同一模拟源地址，队列状态/依赖关系也互不影响。
- 模拟视频按“组”编号：每组首包为关键帧（key），其余为差分帧（diff）。
- 差分帧只有在本组前序帧均已发出（未被舍弃）时才可发出；前序帧一旦被舍弃，
  依赖它的差分帧一律舍弃，直到下一关键帧到达后恢复。
- 队满策略：
  * drop_policy="new"     舍弃新到包（尾弃/tail drop）；
  * drop_policy="queued"  舍弃最早的排队包（队首/head drop），腾位给新到包。
- 最短发包间隔 min_interval_s：相邻两个实际出队包之间至少间隔该时长，
  被舍弃的包不占用发包节拍。
"""
import threading
import time
from collections import deque

TASK_IDLE_TTL = 300.0      # 任务状态空闲多久后清理（秒）
SEQ_LOG_LEN = 30           # 每任务保留的近期包号条数


class PortShaper:
    def __init__(self, switch, port_name, min_interval_s, queue_cap,
                 drop_policy, log_len=SEQ_LOG_LEN):
        if drop_policy not in ("new", "queued"):
            raise ValueError("drop_policy 只能是 new 或 queued")
        self.switch = switch
        self.port_name = port_name
        self.min_interval_s = float(min_interval_s)
        self.queue_cap = int(queue_cap)
        self.drop_policy = drop_policy
        self.log_len = log_len
        # 待发队列：entry = {"msg": ..., "enq_ts": time.time()}
        self.queue = deque()
        # 每试发任务状态（按 task id 索引，与源地址无关）
        self.tasks = {}
        self.total_enq = 0
        self.total_sent = 0
        self.total_drop = 0
        self._last_send_mono = 0.0
        self._stop = threading.Event()
        self._wake = threading.Event()
        self._thread = None

    # ---------------- 任务状态 ----------------
    def _task_state(self, task_id, msg):
        st = self.tasks.get(task_id)
        if st is None:
            st = {
                "task": task_id,
                "src": msg.get("src"),
                "ingress": msg.get("ingress"),
                "group": None,           # 当前组号（最近一个关键帧的组）
                "broken": set(),         # 已有包被舍弃的组号集合
                "rx_count": 0,
                "drop_count": 0,
                "rx_seqs": deque(maxlen=self.log_len),
                "drop_seqs": deque(maxlen=self.log_len),
                "last_active": time.time(),
            }
            self.tasks[task_id] = st
        return st

    def _prune_idle(self):
        """清理长期空闲且队列中已无其包的任务状态（避免内存无限增长）。"""
        now = time.time()
        queued_tasks = {e["msg"].get("task") for e in self.queue}
        stale = [tid for tid, st in self.tasks.items()
                 if now - st["last_active"] > TASK_IDLE_TTL and tid not in queued_tasks]
        for tid in stale:
            self.tasks.pop(tid, None)

    def _record_drop(self, st, msg, reason):
        st["drop_count"] += 1
        st["last_active"] = time.time()
        st["drop_seqs"].appendleft({
            "seq": msg.get("seq"), "reason": reason,
            "frame": msg.get("frame"), "vgroup": msg.get("vgroup"),
            "ts": time.time(),
        })
        self.total_drop += 1
        if msg.get("video"):
            st["broken"].add(msg.get("vgroup"))  # 本组标记为已损坏

    # ---------------- 入队（在 switch 锁内调用） ----------------
    def enqueue(self, msg):
        self._prune_idle()
        task_id = msg.get("task")
        st = self._task_state(task_id, msg)
        st["last_active"] = time.time()

        if msg.get("video"):
            frame = msg.get("frame")
            grp = msg.get("vgroup")
            if frame == "key":
                # 新关键帧：恢复本组（若旧组状态残留则清掉损坏标记）
                st["group"] = grp
                st["broken"].discard(grp)
            else:
                # 差分帧：本组关键帧已见到、且本组尚无任何包被舍弃，才允许排队
                if grp != st["group"] or grp in st["broken"]:
                    self._record_drop(st, msg, "dep")
                    return "dep_drop"

        if len(self.queue) >= self.queue_cap:
            if self.drop_policy == "new":
                # 舍弃新到包
                self._record_drop(st, msg, "full-new")
                return "full_drop"
            # 舍弃最早排队包（队首），腾位后放入新到包
            old = self.queue.popleft()
            old_msg = old["msg"]
            old_st = self.tasks.get(old_msg.get("task"))
            if old_st is not None:
                self._record_drop(old_st, old_msg, "full-queued")
            else:
                self.total_drop += 1

        self.queue.append({"msg": msg, "enq_ts": time.time()})
        self.total_enq += 1
        self._wake.set()
        return "enqueued"

    # ---------------- 出口实收回执（环回接收器调用） ----------------
    def record_rx(self, msg):
        task_id = msg.get("task")
        if task_id is None:
            return
        st = self._task_state(task_id, msg)
        st["rx_count"] += 1
        st["last_active"] = time.time()
        st["rx_seqs"].appendleft({
            "seq": msg.get("seq"), "frame": msg.get("frame"),
            "vgroup": msg.get("vgroup"), "ts": time.time(),
        })

    def reset(self):
        self.queue.clear()
        self.tasks.clear()
        self.total_enq = 0
        self.total_sent = 0
        self.total_drop = 0
        self._last_send_mono = 0.0

    # ---------------- 节拍线程 ----------------
    def _loop(self):
        while not self._stop.is_set():
            to_send = None
            wait_s = 0.5
            with self.switch.lock:
                self._wake.clear()
                if self.queue:
                    now_mono = time.monotonic()
                    due = self._last_send_mono + self.min_interval_s
                    if now_mono < due:
                        # 未到最短发包间隔：睡到到期，或被新入队/停止提前唤醒
                        wait_s = max(0.001, due - now_mono)
                    else:
                        entry = self.queue.popleft()
                        msg = entry["msg"]
                        # 出队前再核一次依赖（队首舍弃策略可能已损坏其所在组）
                        st = self.tasks.get(msg.get("task"))
                        if (msg.get("video") and msg.get("frame") == "diff"
                                and st is not None
                                and (msg.get("vgroup") != st["group"]
                                     or msg.get("vgroup") in st["broken"])):
                            self._record_drop(st, msg, "dep")
                        else:
                            self._last_send_mono = now_mono
                            self.total_sent += 1
                            to_send = msg
            if to_send is not None:
                self.switch.port_send(self.port_name, to_send)
                continue
            # 等待：到期、停止或入队唤醒三者之一
            self._wake.wait(wait_s)

    def start(self):
        self._thread = threading.Thread(
            target=self._loop, daemon=True,
            name=f"shaper-{self.port_name}")
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._wake.set()
        if self._thread is not None:
            self._thread.join(timeout=1.0)

    # ---------------- 状态快照 ----------------
    def state(self):
        now = time.time()
        tasks = []
        for st in sorted(self.tasks.values(), key=lambda s: s["task"]):
            tasks.append({
                "task": st["task"],
                "src": st["src"],
                "ingress": st["ingress"],
                "rx_count": st["rx_count"],
                "drop_count": st["drop_count"],
                "rx_seqs": list(st["rx_seqs"]),
                "drop_seqs": list(st["drop_seqs"]),
                "last_active_ago": round(now - st["last_active"], 2),
            })
        return {
            "min_interval_s": self.min_interval_s,
            "queue_cap": self.queue_cap,
            "drop_policy": self.drop_policy,
            "queue_len": len(self.queue),
            "total_enq": self.total_enq,
            "total_sent": self.total_sent,
            "total_drop": self.total_drop,
            "tasks": tasks,
        }
