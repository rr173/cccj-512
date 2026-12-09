import subprocess, sys, time, psutil, os
proc = subprocess.Popen(
    ["/workspace/.venv/bin/devpi-server", "--serverdir", "/workspace/bench/server",
     "--host", "127.0.0.1", "--port", "3151"])
p = psutil.Process(proc.pid)
try:
    for i in range(12):
        time.sleep(1)
        mi = p.memory_info()
        vmhwm = open(f"/proc/{proc.pid}/status").read()
        hwm = [l for l in vmhwm.splitlines() if l.startswith("VmHWM")][0]
        print(f"t={i+1}s rss={mi.rss/2**20:.1f}MiB {hwm.split()[1]}kB")
finally:
    proc.terminate(); proc.wait(timeout=20)
