"""监看终端模拟：每台终端一个续报线程，可被网管停掉/恢复。"""
import json
import socket
import threading


class TerminalAgents:
    def __init__(self, switch, report_interval=2.0):
        self.switch = switch
        self.report_interval = float(report_interval)
        self._stop = threading.Event()
        self._threads = []
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)

    def start(self):
        for name in self.switch.terminals:
            t = threading.Thread(target=self._loop, args=(name,),
                                 daemon=True, name=f"report-{name}")
            t.start()
            self._threads.append(t)

    def _loop(self, name):
        payload = json.dumps({"type": "report", "terminal": name}).encode()
        addr = self.switch.control_addr
        while not self._stop.is_set():
            with self.switch.lock:
                enabled = self.switch.terminals[name]["reporting"]
            if enabled:
                try:
                    self._sock.sendto(payload, addr)
                except OSError:
                    pass
            self._stop.wait(self.report_interval)

    def stop(self):
        self._stop.set()
        for t in self._threads:
            t.join(timeout=1.0)
