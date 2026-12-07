"""自测：同口订阅交叠、续报超时、名单整份生效、任意源地址试发、Flask API。

运行：python3 tests/selftest.py
（核心用例不依赖 Flask；若环境装有 Flask 会顺带跑 API 用例）
"""
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from app.senders import SenderManager      # noqa: E402
from app.switch import Switch              # noqa: E402
from app.terminals import TerminalAgents   # noqa: E402

BASE = "127.0.0.1"
CONTROL = (BASE, 19100)
ING_A = (BASE, 19111)
ING_B = (BASE, 19112)
P1 = (BASE, 19121)
P2 = (BASE, 19122)

REPORT_INTERVAL = 0.2
SUB_TIMEOUT = 0.7

RESULTS = []


def check(name, cond, detail=""):
    RESULTS.append((name, bool(cond), detail))
    print(f"[{'PASS' if cond else 'FAIL'}] {name}" + (f"  -- {detail}" if detail else ""))


def wait_until(fn, timeout=4.0, step=0.05):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if fn():
            return True
        time.sleep(step)
    return False


def rx_count(sw, port):
    with sw.lock:
        return sw.ports[port]["rx_count"]


def term_active(sw, t):
    with sw.lock:
        return sw.terminals[t]["active"]


def term_sources(sw, t):
    with sw.lock:
        return set(sw.terminals[t]["sources"])


def main():
    sw = Switch(sub_timeout=SUB_TIMEOUT, control_addr=CONTROL)
    sw.add_ingress("A", ING_A)
    sw.add_ingress("B", ING_B)
    sw.add_port("P1", P1, ["T1", "T2", "T3"])
    sw.add_port("P2", P2, ["T4"])
    for t, p in [("T1", "P1"), ("T2", "P1"), ("T3", "P1"), ("T4", "P2")]:
        sw.add_terminal(t, p)
    sw.start()
    agents = TerminalAgents(sw, report_interval=REPORT_INTERVAL)
    agents.start()
    senders = SenderManager(sw)

    try:
        # 全部终端续报起来
        ok = wait_until(lambda: all(term_active(sw, t) for t in ("T1", "T2", "T3", "T4")))
        check("全部终端续报后订阅生效", ok)

        # ---------- 用例1：同口订阅交叠，端口只转一份 ----------
        sw.set_filter("T1", "include", ["10.0.0.8"])
        sw.set_filter("T2", "exclude", [])          # 收全部
        sw.set_filter("T3", "include", ["10.0.0.9"])
        sw.set_filter("T4", "include", ["10.0.0.8"])
        sw.reset()
        sid = senders.create("10.0.0.8", "A", interval_ms=30, count=5)
        wait_until(lambda: rx_count(sw, "P1") >= 5 and rx_count(sw, "P2") >= 5)
        time.sleep(0.3)
        check("同口两个订阅（T1白/T2黑）交叠接受同一源，P1 每包只转一份",
              rx_count(sw, "P1") == 5, f"P1实收={rx_count(sw, 'P1')} 期望=5")
        check("另一口 T4 也接受该源，P2 同样各收一份",
              rx_count(sw, "P2") == 5, f"P2实收={rx_count(sw, 'P2')} 期望=5")
        with sw.lock:
            term_rx = dict(sw.ports["P1"]["term_rx"])
        check("同口各终端共享该份拷贝（T1/T2/T3 各计 5）",
              term_rx == {"T1": 5, "T2": 5, "T3": 5}, str(term_rx))

        # ---------- 用例2：黑/白名单语义 ----------
        sw.set_filter("T2", "exclude", ["10.0.0.8"])  # T2 只不收 .8
        sw.reset()
        senders.create("10.0.0.7", "A", interval_ms=30, count=4)   # 仅 T2 接受
        senders.create("10.0.0.8", "A", interval_ms=30, count=4)   # T1/T4 接受，T2 拒
        senders.create("10.0.0.9", "A", interval_ms=30, count=4)   # 仅 T3 接受
        wait_until(lambda: rx_count(sw, "P1") >= 12 and rx_count(sw, "P2") >= 4)
        time.sleep(0.3)
        check("白/黑名单混合：P1 收齐 .7(T2) .8(T1) .9(T3) 共 12 包",
              rx_count(sw, "P1") == 12, f"P1实收={rx_count(sw, 'P1')} 期望=12")
        check("P2 的 T4 白名单只放 .8：实收 4 包",
              rx_count(sw, "P2") == 4, f"P2实收={rx_count(sw, 'P2')} 期望=4")

        # ---------- 用例3：续报超时只撤掉该终端的订阅 ----------
        sw.set_reporting("T1", False)
        sw.set_reporting("T2", False)
        ok = wait_until(lambda: not term_active(sw, "T1") and not term_active(sw, "T2"),
                        timeout=SUB_TIMEOUT + 2.0)
        check("停掉 T1/T2 续报后，其订阅超时被撤", ok)
        check("T3/T4 订阅不受影响",
              term_active(sw, "T3") and term_active(sw, "T4"))
        sw.reset()
        senders.create("10.0.0.8", "A", interval_ms=30, count=4)  # T1/T2 已撤，T3 拒
        senders.create("10.0.0.9", "A", interval_ms=30, count=4)  # T3 仍接受
        wait_until(lambda: rx_count(sw, "P2") >= 4 and rx_count(sw, "P1") >= 4)
        time.sleep(0.3)
        check("超时后 .8 不再转到 P1（仅剩 T3 且不收 .8），P1 只收 .9 的 4 包",
              rx_count(sw, "P1") == 4, f"P1实收={rx_count(sw, 'P1')} 期望=4")
        check("T4 未停续报，P2 仍收 .8 的 4 包",
              rx_count(sw, "P2") == 4, f"P2实收={rx_count(sw, 'P2')} 期望=4")
        # 恢复续报 → 重新生效
        sw.set_reporting("T1", True)
        ok = wait_until(lambda: term_active(sw, "T1"))
        sw.reset()
        senders.create("10.0.0.8", "A", interval_ms=30, count=2)
        wait_until(lambda: rx_count(sw, "P1") >= 2)
        time.sleep(0.2)
        check("T1 恢复续报后订阅重新生效，P1 再收 .8",
              ok and rx_count(sw, "P1") == 2, f"P1实收={rx_count(sw, 'P1')} 期望=2")

        # ---------- 用例4：名单整份生效，失败沿用原名单 ----------
        before = term_sources(sw, "T3")
        ok1, _ = sw.set_filter("T3", "include", ["10.0.0.9", "999.1.1.1"])
        check("含非法地址的整份修改被拒", not ok1)
        check("修改失败后沿用原名单", term_sources(sw, "T3") == before,
              f"当前={sorted(term_sources(sw, 'T3'))}")
        ok2, _ = sw.set_filter("T3", "include", ["::1"])
        check("IPv6 地址被拒（只接受 IPv4）", not ok2 and term_sources(sw, "T3") == before)
        ok3, _ = sw.set_filter("T3", "bogus", [])
        check("非法模式被拒", not ok3 and term_sources(sw, "T3") == before)
        ok4, _ = sw.set_filter("T3", "include", ["10.0.0.7", "10.0.0.7", " 10.0.0.7 "])
        check("合法整份替换生效并去重", ok4 and term_sources(sw, "T3") == {"10.0.0.7"})
        sw.reset()
        senders.create("10.0.0.9", "A", interval_ms=30, count=3)  # 已不在名单
        senders.create("10.0.0.7", "A", interval_ms=30, count=3)  # 新名单
        wait_until(lambda: rx_count(sw, "P1") >= 3)
        time.sleep(0.3)
        check("整份替换后旧源 .9 不再收、新源 .7 收 3 包",
              rx_count(sw, "P1") == 3, f"P1实收={rx_count(sw, 'P1')} 期望=3")

        # ---------- 用例5：接入口 B + 任意模拟源地址 ----------
        sw.set_filter("T4", "exclude", [])  # T4 收全部
        sw.reset()
        senders.create("203.0.113.99", "B", interval_ms=30, count=3)
        wait_until(lambda: rx_count(sw, "P2") >= 3)
        time.sleep(0.2)
        with sw.lock:
            ing_b_rx = sw.ingress["B"]["rx"]
        check("任意模拟源地址 203.0.113.99 经接入口 B 试发，P2 实收 3 包",
              rx_count(sw, "P2") == 3 and ing_b_rx == 3,
              f"P2实收={rx_count(sw, 'P2')} 接入口B收={ing_b_rx}")

        # ---------- 用例6：Flask API（若可用） ----------
        try:
            from app.web import create_app
        except ImportError:
            check("Flask API 用例（环境无 Flask，跳过）", True, "skipped")
        else:
            app = create_app(sw, senders, meta={"report_interval": REPORT_INTERVAL})
            c = app.test_client()
            r = c.get("/api/state")
            check("GET /api/state 返回 200 且含终端", r.status_code == 200 and
                  "T1" in r.get_json()["terminals"])
            r = c.post("/api/terminal/T3/filter",
                       json={"mode": "include", "sources": ["10.0.0.9", "bad"]})
            check("API 非法名单返回 400 且原名单不变",
                  r.status_code == 400 and term_sources(sw, "T3") == {"10.0.0.7"})
            r = c.post("/api/terminal/T3/filter",
                       json={"mode": "exclude", "sources": ["10.0.0.1"]})
            check("API 合法名单整份生效",
                  r.status_code == 200 and term_sources(sw, "T3") == {"10.0.0.1"})
            r = c.post("/api/terminal/T1/reporting", json={"enabled": False})
            check("API 停掉 T1 续报", r.status_code == 200 and not sw.terminals["T1"]["reporting"])
            c.post("/api/terminal/T1/reporting", json={"enabled": True})
            r = c.post("/api/senders", json={"src": "999.1.1.1", "ingress": "A"})
            check("API 非法模拟源地址返回 400", r.status_code == 400)
            r = c.post("/api/senders", json={"src": "198.51.100.2", "ingress": "A",
                                             "interval_ms": 30, "count": 3})
            ok = r.status_code == 200
            check("API 启动编号包试发", ok)
            if ok:
                sid = r.get_json()["id"]
                wait_until(lambda: not senders.state()[-1]["running"], timeout=3)
                sent = [s for s in senders.state() if s["id"] == sid][0]["sent"]
                check("编号包按数量发完（3 包）", sent == 3, f"已发={sent}")
                r = c.post(f"/api/senders/{sid}/stop")
                check("API 停止发送器", r.status_code == 200)
    finally:
        agents.stop()
        sw.stop()

    failed = [n for n, ok, _ in RESULTS if not ok]
    print(f"\n==== {len(RESULTS) - len(failed)}/{len(RESULTS)} 通过 ====")
    if failed:
        print("未通过：", *failed, sep="\n  - ")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
