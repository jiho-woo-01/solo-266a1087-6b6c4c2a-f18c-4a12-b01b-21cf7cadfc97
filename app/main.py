"""装配：本地 UDP 转发器 + 两个模拟接入口 + 终端续报代理 + Flask 联调页。

拓扑（均为本机 UDP，可在容器内独立运行）：
  接入口 A  127.0.0.1:9011 ─┐
  接入口 B  127.0.0.1:9012 ─┼─ 转发器（控制口 127.0.0.1:9000）
                            ├─ 出口 P1 127.0.0.1:9021 → 终端 T1/T2/T3
                            └─ 出口 P2 127.0.0.1:9022 → 终端 T4
"""
import os

from .senders import SenderManager
from .switch import Switch
from .terminals import TerminalAgents
from .web import create_app

TOPOLOGY = {
    "ingress": {"A": 9011, "B": 9012},
    "ports": {"P1": (9021, ["T1", "T2", "T3"]), "P2": (9022, ["T4"])},
    "control": 9000,
}


def build():
    group = os.environ.get("GROUP", "239.10.10.10")
    sub_timeout = float(os.environ.get("SUB_TIMEOUT", "6"))
    report_interval = float(os.environ.get("REPORT_INTERVAL", "2"))
    base = os.environ.get("BIND_HOST", "127.0.0.1")
    # P1 模拟视频流量整形参数（P2 与普通试发不受影响，仍走直发）
    p1_min_interval_ms = float(os.environ.get("P1_SHAPER_MIN_INTERVAL_MS", "200"))
    p1_queue_cap = int(os.environ.get("P1_SHAPER_QUEUE_CAP", "8"))
    p1_drop_policy = os.environ.get("P1_SHAPER_DROP", "new").strip()

    sw = Switch(group=group, sub_timeout=sub_timeout,
                control_addr=(base, TOPOLOGY["control"]))
    for name, port_no in TOPOLOGY["ingress"].items():
        sw.add_ingress(name, (base, port_no))
    for pname, (port_no, terms) in TOPOLOGY["ports"].items():
        sw.add_port(pname, (base, port_no), terms)
        for t in terms:
            sw.add_terminal(t, pname)
    # 仅 P1 挂整形队列；最短发包间隔、待发包数上限、队满舍弃策略均来自配置
    sw.add_shaper("P1", p1_min_interval_ms / 1000.0, p1_queue_cap, p1_drop_policy)
    agents = TerminalAgents(sw, report_interval=report_interval)
    senders = SenderManager(sw)
    meta = {
        "report_interval": report_interval,
        "p1_shaper": {
            "min_interval_ms": p1_min_interval_ms,
            "queue_cap": p1_queue_cap,
            "drop_policy": p1_drop_policy,
        },
    }
    return sw, agents, senders, meta


def main():
    sw, agents, senders, meta = build()
    sw.start()
    agents.start()
    app = create_app(sw, senders, meta=meta)
    web_port = int(os.environ.get("WEB_PORT", "8080"))
    app.run(host="0.0.0.0", port=web_port, threaded=True)


if __name__ == "__main__":
    main()
