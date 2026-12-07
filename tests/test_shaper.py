"""整形队列自测：模拟视频组帧、队满两种舍弃策略、差分帧依赖舍弃与关键帧恢复、
同源地址多试发任务隔离、普通试发/P2 直发不受整形影响。

运行：python3 tests/test_shaper.py
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.senders import SenderManager      # noqa: E402
from app.switch import Switch              # noqa: E402
from app.terminals import TerminalAgents   # noqa: E402

BASE = "127.0.0.1"
# 与 selftest.py 错开端口，避免本机并发冲突
CONTROL = (BASE, 19200)
ING_A = (BASE, 19211)
ING_B = (BASE, 19212)
P1 = (BASE, 19221)
P2 = (BASE, 19222)

REPORT_INTERVAL = 0.2
SUB_TIMEOUT = 5.0

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail else ""))


def wait_until(fn, timeout=6.0, step=0.02):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if fn():
            return True
        time.sleep(step)
    return False


def build(drop_policy):
    sw = Switch(sub_timeout=SUB_TIMEOUT, control_addr=CONTROL)
    sw.add_ingress("A", ING_A)
    sw.add_ingress("B", ING_B)
    sw.add_port("P1", P1, ["T1"])
    sw.add_port("P2", P2, ["T2"])
    sw.add_terminal("T1", "P1")
    sw.add_terminal("T2", "P2")
    # P1：最短发包间隔 50ms，队列容量 4
    sw.add_shaper("P1", min_interval_s=0.05, queue_cap=4, drop_policy=drop_policy)
    sw.start()
    agents = TerminalAgents(sw, report_interval=REPORT_INTERVAL)
    agents.start()
    senders = SenderManager(sw)
    ok = wait_until(lambda: sw.terminals["T1"]["active"] and sw.terminals["T2"]["active"])
    assert ok, "终端续报未生效"
    return sw, agents, senders


def shaper_task(sw, task_id):
    with sw.lock:
        sh = sw.shapers["P1"]
        return sh.tasks.get(task_id), sh


def rx_seqs(sw, task_id):
    st, _ = shaper_task(sw, task_id)
    return sorted(r["seq"] for r in st["rx_seqs"])


def drop_seqs(sw, task_id):
    st, _ = shaper_task(sw, task_id)
    return sorted(r["seq"] for r in st["drop_seqs"])


def drop_reasons(sw, task_id):
    st, _ = shaper_task(sw, task_id)
    return {r["seq"]: r["reason"] for r in st["drop_seqs"]}


def wait_sender(senders, sid, timeout=8.0):
    wait_until(lambda: all(not s["running"] for s in senders.state()
                           if s["id"] == sid), timeout=timeout)


def case_frame_marking_and_bypass():
    print("\n== 用例 A：视频打帧标记；普通试发与 P2 走直发，不进整形队列 ==")
    sw, agents, senders = build("new")
    try:
        sw.set_filter("T1", "exclude", [])   # 收全部
        sw.set_filter("T2", "exclude", [])
        # A1 视频流：每组 3 包（key,diff,diff），共 6 包两组；慢速发送不触发队满
        vid = senders.create("10.1.1.1", "A", interval_ms=60, count=6,
                             video=True, group_size=3)
        wait_sender(senders, vid)
        time.sleep(0.6)  # 等整形器排空（6 包 * 50ms 节拍）
        st, sh = shaper_task(sw, vid)
        check("视频 6 包全部经整形发出、无丢弃",
              st is not None and st["rx_count"] == 6 and st["drop_count"] == 0,
              f"rx={st and st['rx_count']} drop={st and st['drop_count']}")
        check("每组首包为关键帧、其余为差分帧（1/4=key，其余 diff）",
              sorted((r["seq"], r["frame"], r["vgroup"]) for r in st["rx_seqs"]) ==
              [(1, "key", 1), (2, "diff", 1), (3, "diff", 1),
               (4, "key", 2), (5, "diff", 2), (6, "diff", 2)])
        # 普通试发：不进整形队列，P1/P2 直发
        before_p1, before_p2 = sw.ports["P1"]["rx_count"], sw.ports["P2"]["rx_count"]
        nrm = senders.create("10.1.1.2", "A", interval_ms=20, count=5)
        wait_sender(senders, nrm)
        time.sleep(0.3)
        check("普通试发不进整形队列（无 task 状态、队列无累计丢弃）",
              nrm not in sh.tasks and sh.total_drop == 0)
        check("普通试发 P1/P2 均直发实收 5 包",
              sw.ports["P1"]["rx_count"] - before_p1 == 5 and
              sw.ports["P2"]["rx_count"] - before_p2 == 5,
              f"P1+={sw.ports['P1']['rx_count'] - before_p1} "
              f"P2+={sw.ports['P2']['rx_count'] - before_p2}")
    finally:
        agents.stop()
        sw.stop()


def case_tail_drop_recovery():
    print("\n== 用例 B：队满弃新到包（new）；前序帧被弃→差分帧连弃→下一关键帧恢复 ==")
    sw, agents, senders = build("new")
    try:
        sw.set_filter("T1", "exclude", [])
        # 每组 4 包；快速灌入 12 包（3 组），队列容量 4、出队 50ms/包 → 必然队满
        sid = senders.create("10.2.2.2", "A", interval_ms=10, count=12,
                             video=True, group_size=4)
        wait_sender(senders, sid, timeout=6.0)
        # 等队列排空（最多 12 包 * 50ms）
        wait_until(lambda: len(shaper_task(sw, sid)[1].queue) == 0, timeout=8.0)
        time.sleep(0.3)
        st, sh = shaper_task(sw, sid)
        rx = rx_seqs(sw, sid)
        drops = drop_seqs(sw, sid)
        check("存在队满丢弃（弃新到包 full-new）",
              st["drop_count"] > 0 and "full-new" in set(drop_reasons(sw, sid).values()),
              f"drop={st['drop_count']} reasons={set(drop_reasons(sw, sid).values())}")
        check("实收与丢弃包号不重叠且并集为全部 12 包",
              set(rx).isdisjoint(drops) and set(rx) | set(drops) == set(range(1, 13)),
              f"rx={rx} drops={drops}")
        check("差分帧依赖规则：被弃组的后续差分帧均未实收",
              _deps_respected(sw, sid, group_size=4, total=12))
        check("下一关键帧恢复：至少一个关键帧（seq=1/5/9）被实收",
              any(s in rx for s in (1, 5, 9)), f"rx={rx}")
        check("出口 P1 实收数 == 整形器记录的任务实收数",
              sw.ports["P1"]["rx_count"] == st["rx_count"] == len(rx))
    finally:
        agents.stop()
        sw.stop()


def _vmsg(task, seq, group_size):
    vgroup = (seq - 1) // group_size + 1
    frame = "key" if (seq - 1) % group_size == 0 else "diff"
    return {"type": "data", "src": "10.4.4.4", "group": sw_group_holder[0],
            "seq": seq, "task": task, "video": True, "frame": frame,
            "vgroup": vgroup, "group_size": group_size}


sw_group_holder = ["239.10.10.10"]


def case_enqueue_unit():
    print("\n== 用例 F1（入队级，持锁单测）：队满两种舍弃与损坏组标记 ==")
    for policy in ("new", "queued"):
        sw, agents, senders = build(policy)
        sw_group_holder[0] = sw.group
        try:
            sh = sw.shapers["P1"]
            task = 900
            gs = 4
            with sw.lock:
                r = [sh.enqueue(_vmsg(task, seq, gs)) for seq in range(1, 5)]
                check(f"[{policy}] 灌满 4 包均入队",
                      all(x == "enqueued" for x in r), str(r))
                # seq=4 同组再构造一个差分帧（同属组 1），触发队满
                overflow = dict(_vmsg(task, 4, gs))
                overflow["seq"] = 40          # 仍属组 1：(40-1)//4+1 = 10…改用手工字段
                overflow["vgroup"] = 1
                overflow["frame"] = "diff"
                r5 = sh.enqueue(overflow)
                drops = {d["seq"]: d["reason"] for d in sh.tasks[task]["drop_seqs"]}
                if policy == "new":
                    check("[new] 队满弃新到包：溢出包返回 full_drop 且原因 full-new",
                          r5 == "full_drop" and 40 in drops and drops[40] == "full-new",
                          str(drops))
                else:
                    check("[queued] 队满弃最早排队包：#1 被 full-queued，溢出包入队",
                          r5 == "enqueued" and drops.get(1) == "full-queued", str(drops))
                check(f"[{policy}] 发生舍弃后被弃包所在组（组1）立即标记损坏",
                      1 in sh.tasks[task]["broken"],
                      f"broken={sorted(sh.tasks[task]['broken'])}")
            # 用全新任务验证“越组差分帧”（无本组关键帧 → 依赖舍弃），避免组状态串扰
            with sw.lock:
                task2 = 950
                # 新任务首个包即差分帧（seq=14 属组 4，组 4 关键帧从未出现）
                r_orphan = sh.enqueue(_vmsg(task2, 14, gs))
                check(f"[{policy}] 缺少本组关键帧的差分帧直接依赖舍弃",
                      r_orphan == "dep_drop", f"got={r_orphan}")
        finally:
            agents.stop()
            sw.stop()


def case_dequeue_recheck():
    print("\n== 用例 F2（出队级）：排队期间所在组损坏 → 差分帧出队前二次核验舍弃，关键帧作恢复锚点 ==")
    sw, agents, senders = build("queued")
    sw_group_holder[0] = sw.group
    try:
        sh = sw.shapers["P1"]
        task = 901
        gs = 4
        with sw.lock:
            # 手工构造：组 2 的关键帧+差分帧在队列里，再把组 2 标记为已损坏
            sh.enqueue(_vmsg(task, 5, gs))   # 组2 关键帧
            sh.enqueue(_vmsg(task, 6, gs))   # 组2 差分帧
            sh.tasks[task]["broken"].add(2)
            queued_before = [e["msg"]["seq"] for e in sh.queue]
            check("构造出损坏组仍有排队包的场景", queued_before == [5, 6], str(queued_before))
        # 节拍线程逐个出队：关键帧无依赖允许发出（恢复锚点），差分帧被二次核验舍弃
        ok = wait_until(lambda: {d["seq"] for d in sh.tasks[task]["drop_seqs"]} >= {6},
                        timeout=3.0)
        check("损坏组的差分帧 #6 出队前被二次核验舍弃（不发往出口）", ok,
              f"drops={[d['seq'] for d in sh.tasks[task]['drop_seqs']]}")
        ok2 = wait_until(lambda: 5 in rx_seqs(sw, task), timeout=3.0)
        check("损坏组的关键帧 #5 作为恢复锚点照常发出并被实收", ok2,
              f"rx={rx_seqs(sw, task)}")
        # 下一关键帧（组 3，seq=9）到达 → 恢复
        with sw.lock:
            r9 = sh.enqueue(_vmsg(task, 9, gs))
            r10 = sh.enqueue(_vmsg(task, 10, gs))
            check("下一关键帧 #9 入队且组 3 未标记损坏",
                  r9 == "enqueued" and 3 not in sh.tasks[task]["broken"])
            check("恢复后差分帧 #10 正常入队", r10 == "enqueued")
        ok = wait_until(lambda: 9 in rx_seqs(sw, task) and 10 in rx_seqs(sw, task),
                        timeout=3.0)
        check("恢复后的 #9/#10 均被 P1 实收", ok, f"rx={rx_seqs(sw, task)}")
    finally:
        agents.stop()
        sw.stop()


def case_e2e_recovery():
    print("\n== 用例 F3（端到端，两种策略）：突发队满丢弃后，下一关键帧组完整恢复 ==")
    for policy in ("new", "queued"):
        sw, agents, senders = build(policy)
        try:
            sw.set_filter("T1", "exclude", [])
            # 突发组：8 包两组、快速灌入，必然队满并产生丢弃
            sid = senders.create("10.7.7.7", "A", interval_ms=10, count=8,
                                 video=True, group_size=4)
            wait_sender(senders, sid)
            wait_until(lambda: len(shaper_task(sw, sid)[1].queue) == 0, timeout=6.0)
            st1, _ = shaper_task(sw, sid)
            check(f"[{policy}] 突发阶段确实发生整形丢弃",
                  st1["drop_count"] > 0, f"drop={st1['drop_count']}")
            # 新试发任务（包号重新从 1 起）：慢速发送，作为“下一关键帧”恢复组
            sid2 = senders.create("10.7.7.7", "A", interval_ms=60, count=4,
                                  video=True, group_size=4)
            wait_sender(senders, sid2)
            time.sleep(0.4)
            rx = set(rx_seqs(sw, sid2))
            check(f"[{policy}] 下一关键帧组完整恢复：新任务 #1~#4（关键+3差分）全部实收",
                  rx == {1, 2, 3, 4}, f"rx={sorted(rx)}")
            st2, _ = shaper_task(sw, sid2)
            check(f"[{policy}] 恢复组零丢弃", st2["drop_count"] == 0,
                  f"drop={st2['drop_count']}")
        finally:
            agents.stop()
            sw.stop()


def case_head_drop():
    print("\n== 用例 C：队满弃最早排队包（queued）；被弃包的差分帧依赖连弃，关键帧恢复 ==")
    sw, agents, senders = build("queued")
    try:
        sw.set_filter("T1", "exclude", [])
        sid = senders.create("10.3.3.3", "A", interval_ms=10, count=12,
                             video=True, group_size=4)
        wait_sender(senders, sid, timeout=6.0)
        wait_until(lambda: len(shaper_task(sw, sid)[1].queue) == 0, timeout=8.0)
        time.sleep(0.3)
        st, sh = shaper_task(sw, sid)
        rx = rx_seqs(sw, sid)
        drops = drop_seqs(sw, sid)
        reasons = set(drop_reasons(sw, sid).values())
        check("存在队满舍弃排队包（full-queued）",
              "full-queued" in reasons, f"reasons={reasons}")
        check("不会出现 full-new 原因", "full-new" not in reasons)
        check("实收与丢弃不重叠且并集为 12 包",
              set(rx).isdisjoint(drops) and set(rx) | set(drops) == set(range(1, 13)),
              f"rx={rx} drops={drops}")
        check("差分帧依赖规则：队首包被弃后同组后续差分帧一并舍弃",
              _deps_respected(sw, sid, group_size=4, total=12))
        check("下一关键帧到达后恢复（有关键帧被实收且其后有差分帧实收）",
              _recovered_after_key(rx, group_size=4), f"rx={rx}")
    finally:
        agents.stop()
        sw.stop()


def case_same_source_concurrent():
    print("\n== 用例 D：同源地址两个试发任务，整形状态按任务各自独立判断 ==")
    sw, agents, senders = build("new")
    try:
        sw.set_filter("T1", "exclude", [])
        # 两个任务同一模拟源 10.9.9.9，参数一致、并发启动
        s1 = senders.create("10.9.9.9", "A", interval_ms=10, count=8,
                            video=True, group_size=4)
        s2 = senders.create("10.9.9.9", "A", interval_ms=10, count=8,
                            video=True, group_size=4)
        for sid in (s1, s2):
            wait_sender(senders, sid, timeout=6.0)
        wait_until(lambda: len(shaper_task(sw, s1)[1].queue) == 0, timeout=8.0)
        time.sleep(0.3)
        st1, sh = shaper_task(sw, s1)
        st2, _ = shaper_task(sw, s2)
        check("两个任务在整形器中各自独立建账（task id 不同）",
              st1 is not None and st2 is not None and st1["task"] != st2["task"]
              and st1["src"] == st2["src"] == "10.9.9.9")
        check("两任务实收/丢弃计数各自独立，且合计守恒（各 8 包）",
              st1["rx_count"] + st1["drop_count"] == 8 and
              st2["rx_count"] + st2["drop_count"] == 8,
              f"t1 rx/drop={st1['rx_count']}/{st1['drop_count']} "
              f"t2 rx/drop={st2['rx_count']}/{st2['drop_count']}")
        # 任务 1 的包号集合独立（都从 1 开始编号，但互不串账）
        check("两任务包号都从 1 起编且记录互不串扰",
              sorted(r["seq"] for r in st1["rx_seqs"]) and
              max(r["seq"] for r in list(st1["rx_seqs"]) + list(st1["drop_seqs"])) <= 8 and
              max(r["seq"] for r in list(st2["rx_seqs"]) + list(st2["drop_seqs"])) <= 8)
        check("两任务的依赖规则各自成立",
              _deps_respected(sw, s1, 4, 8) and _deps_respected(sw, s2, 4, 8),
              f"t1 rx={rx_seqs(sw, s1)} t2 rx={rx_seqs(sw, s2)}")
    finally:
        agents.stop()
        sw.stop()


def case_unsubscribed_not_queued():
    print("\n== 用例 E：未被 P1 订阅选中的视频包不进整形队列（仍按原订阅决策） ==")
    sw, agents, senders = build("new")
    try:
        sw.set_filter("T1", "include", ["10.5.5.5"])  # 只收 .5
        sw.set_filter("T2", "exclude", [])
        sid = senders.create("10.6.6.6", "A", interval_ms=20, count=8,
                             video=True, group_size=4)  # P1 不收，P2 收
        wait_sender(senders, sid)
        time.sleep(0.4)
        st, sh = shaper_task(sw, sid)
        check("P1 未订阅该源：整形器无该任务、无入队",
              st is None and sh.total_enq == 0 and len(sh.queue) == 0)
        check("P2 按原订阅照常直发实收 8 包",
              sw.ports["P2"]["rx_count"] == 8, f"P2={sw.ports['P2']['rx_count']}")
        check("P1 实收 0", sw.ports["P1"]["rx_count"] == 0)
    finally:
        agents.stop()
        sw.stop()


def _deps_respected(sw, task_id, group_size, total):
    """规则：任一被实收的差分帧，其同组所有前序帧必须也被实收。"""
    rx = set(rx_seqs(sw, task_id))
    for seq in rx:
        if (seq - 1) % group_size == 0:
            continue  # 关键帧无依赖
        grp_start = ((seq - 1) // group_size) * group_size + 1
        for prev in range(grp_start, seq):
            if prev not in rx:
                return False
    # 且所有包要么实收要么被弃
    drops = set(drop_seqs(sw, task_id))
    return rx | drops == set(range(1, total + 1))


def _recovered_after_key(rx, group_size):
    for seq in sorted(rx):
        if (seq - 1) % group_size == 0:  # 关键帧
            if seq + 1 in rx:            # 其后差分帧能正常实收 → 已恢复
                return True
    return False


def main():
    case_frame_marking_and_bypass()
    case_tail_drop_recovery()
    case_head_drop()
    case_same_source_concurrent()
    case_unsubscribed_not_queued()
    case_enqueue_unit()
    case_dequeue_recheck()
    case_e2e_recovery()
    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n==== {len(RESULTS) - len(failed)}/{len(RESULTS)} 通过 ====")
    if failed:
        print("未通过：", *failed, sep="\n  - ")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
