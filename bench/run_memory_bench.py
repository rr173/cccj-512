"""Measure server RSS growth during one 384 MiB batch release.

Starts an isolated devpi-server, warms it up, records the pre-request RSS of
the server process, posts the batch ZIP, then records the peak RSS while the
request runs and verifies the published files.

Run with -I.  Usage: run_memory_bench.py <data_dir> <server_dir> <port>
"""
import base64
import gc
import hashlib
import json
import os
import subprocess
import sys
import time
import urllib.request
import urllib.error
import urllib.parse

import psutil


def http(method, url, data=None, headers=None):
    req = urllib.request.Request(url, data=data, method=method,
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read(), dict(r.headers)
    except urllib.error.HTTPError as e:
        return e.code, e.read(), dict(e.headers)


def wait_ready(port, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            http("GET", f"http://127.0.0.1:{port}/+status")
            return
        except OSError:
            time.sleep(0.3)
    raise RuntimeError("server did not start")


def main():
    data_dir, server_dir, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
    os.makedirs(server_dir, exist_ok=True)
    exe = "/workspace/.venv/bin/devpi-server"
    if not os.path.exists(os.path.join(server_dir, ".nodeinfo")):
        init = subprocess.run(
            ["/workspace/.venv/bin/devpi-init", "--serverdir", server_dir],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        assert init.returncode == 0, init.stdout.decode()[:500]
    proc = subprocess.Popen(
        [exe, "--serverdir", server_dir, "--host", "127.0.0.1",
         "--port", str(port), "--threads", "4"],
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        wait_ready(port)
        psproc = psutil.Process(proc.pid)

        # create user and private index using root login
        status, body, _ = http("GET", f"http://127.0.0.1:{port}/+status")
        assert status == 200, (status, body[:200])
        status, body, _ = http("POST", f"http://127.0.0.1:{port}/+login",
                               data=json.dumps({"user": "root", "password": ""}).encode(),
                               headers={"Content-Type": "application/json",
                                        "Accept": "application/json"})
        assert status == 200, (status, body[:300])
        pw = json.loads(body)["result"]["password"]
        auth = "Basic " + base64.b64encode(f"root:{pw}".encode()).decode()
        auth_headers = {"Accept": "application/json",
                        "Content-Type": "application/json",
                        "Authorization": auth}
        code, body, _ = http(
            "PUT", f"http://127.0.0.1:{port}/root/dev",
            data=json.dumps({}).encode(), headers=auth_headers)
        assert code == 200, (code, body[:200])

        # warm up: small batch on a throwaway project, then free the peak.
        # A big argon2 startup transient inflates VmHWM before the server is
        # idle, so the contract metric is the sampled current-RSS growth over
        # this warmed, garbage-collected baseline.
        warm_zip = build_warm_zip()
        code, body, _ = http(
            "POST",
            f"http://127.0.0.1:{port}/root/dev/+batch/warm/1.0",
            data=warm_zip,
            headers={"Authorization": auth, "Content-Type": "application/zip",
                     "Accept": "application/json"})
        assert code == 201, (code, body[:200])
        # exercise a download to warm all serving paths
        warm_simple = get_simple(port, "warm")
        assert warm_simple["files"]
        gc.collect()
        time.sleep(1.0)
        gc.collect()
        time.sleep(1.0)
        baseline_hwm = psproc.memory_info().rss  # current RSS after warmup
        baseline_vmhwm = read_vmhwm(proc.pid)
        print(f"baseline RSS={baseline_hwm / 2**20:.1f} MiB "
              f"VmHWM={baseline_vmhwm / 2**20:.1f} MiB")

        # sample RSS in a background thread while the request runs
        peak = {"rss": 0}
        stop = {"v": False}

        import threading

        def sampler():
            while not stop["v"]:
                try:
                    rss = psproc.memory_info().rss
                    if rss > peak["rss"]:
                        peak["rss"] = rss
                except psutil.Error:
                    return
                time.sleep(0.05)

        t = threading.Thread(target=sampler)
        t.start()
        t0 = time.time()
        with open(os.path.join(data_dir, "batch.zip"), "rb") as f:
            zip_bytes = f.read()
        code, body, headers = http(
            "POST",
            f"http://127.0.0.1:{port}/root/dev/+batch/bigpkg/1.0",
            data=zip_bytes,
            headers={"Authorization": auth, "Content-Type": "application/zip",
                     "Accept": "application/json"})
        elapsed = time.time() - t0
        stop["v"] = True
        t.join()
        print("upload status:", code, "elapsed: %.1fs" % elapsed)
        assert code == 201, body[:300]
        result = json.loads(body)
        assert len(result["result"]["files"]) == 8

        peak_hwm = read_vmhwm(proc.pid)
        peak_sampled = peak["rss"]
        delta_hwm = peak_hwm - baseline_vmhwm
        delta_sampled = peak_sampled - baseline_hwm
        print(f"peak sampled RSS={peak_sampled / 2**20:.1f} MiB "
              f"(delta {delta_sampled / 2**20:.1f} MiB)")
        print(f"VmHWM={peak_hwm / 2**20:.1f} MiB "
              f"(delta {delta_hwm / 2**20:.1f} MiB)")

        # verify simple index lists all 8 files with correct digests
        simple = get_simple(port, "bigpkg")
        files = simple["files"]
        assert len(files) == 8, len(files)
        expected = {}
        with open(os.path.join(data_dir, "expected.txt")) as f:
            for line in f:
                name, digest = line.split()
                expected[name] = digest
        got_names = set()
        for entry in files:
            got_names.add(entry["filename"])
            assert entry["hashes"]["sha256"] == expected[entry["filename"]]
        assert got_names == set(expected)

        # download every wheel and compare bytes with the originals
        base = f"http://127.0.0.1:{port}/root/dev/+simple/bigpkg/"
        for name, digest in expected.items():
            url = next(e["url"] for e in files if e["filename"] == name)
            if url.startswith("/"):
                url = f"http://127.0.0.1:{port}{url}"
            elif not url.startswith("http"):
                url = urllib.parse.urljoin(base, url)
            code, data, _ = http("GET", url)
            assert code == 200, name
            assert hashlib.sha256(data).hexdigest() == digest, name
            print("verified", name, len(data))

        limit = 96 * 2**20
        ok = delta_hwm <= limit and delta_sampled <= limit
        print("MEMORY_LIMIT_OK:", ok,
              f"(limit {limit / 2**20:.0f} MiB, "
              f"hwm delta {delta_hwm / 2**20:.1f}, "
              f"sampled delta {delta_sampled / 2**20:.1f})")
        return 0 if ok else 1
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=20)
        except subprocess.TimeoutExpired:
            proc.kill()


def read_vmhwm(pid):
    with open(f"/proc/{pid}/status") as f:
        for line in f:
            if line.startswith("VmHWM:"):
                return int(line.split()[1]) * 1024
    raise RuntimeError("VmHWM unavailable")


def get_simple(port, project):
    code, body, _ = http(
        "GET",
        f"http://127.0.0.1:{port}/root/dev/+simple/{project}/",
        headers={"Accept": "application/vnd.pypi.simple.v1+json"})
    assert code == 200, code
    return json.loads(body)


def build_warm_zip():
    import io
    import zipfile
    wheel = io.BytesIO()
    with zipfile.ZipFile(wheel, "w") as zf:
        zf.writestr("warm-1.0.dist-info/METADATA",
                    "Metadata-Version: 2.1\nName: warm\nVersion: 1.0\n")
        zf.writestr("warm-1.0.dist-info/WHEEL", "Wheel-Version: 1.0\n")
        zf.writestr("warm-1.0.dist-info/RECORD", "")
    outer = io.BytesIO()
    with zipfile.ZipFile(outer, "w") as zf:
        zf.writestr("warm-1.0-py3-none-any.whl", wheel.getvalue())
    return outer.getvalue()


if __name__ == "__main__":
    sys.exit(main())
