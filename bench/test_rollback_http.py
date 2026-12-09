"""Real-server rollback check: a failure mid-publication leaves no trace.

Runs against an isolated devpi-server (separate process), so a 500 is a real
HTTP response rather than an in-process re-raised exception.
Run with -I.  Usage: test_rollback_http.py <server_dir> <port>
"""
import base64
import io
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
import zipfile


def http(method, url, data=None, headers=None):
    req = urllib.request.Request(url, data=data, method=method,
                                 headers=headers or {})
    try:
        with urllib.request.urlopen(req) as r:
            return r.status, r.read()
    except urllib.error.HTTPError as e:
        return e.code, e.read()


def wait_ready(port, timeout=60):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            http("GET", f"http://127.0.0.1:{port}/+status")
            return
        except OSError:
            time.sleep(0.3)
    raise RuntimeError("server did not start")


def wheel_bytes(project, version, tag):
    name_part = project.replace("-", "_")
    fn = f"{name_part}-{version}-{tag}.whl"
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            f"{name_part}-{version}.dist-info/METADATA",
            f"Metadata-Version: 2.1\nName: {project}\nVersion: {version}\n")
        zf.writestr(f"{name_part}-{version}.dist-info/WHEEL",
                    "Wheel-Version: 1.0\n")
        zf.writestr(f"{name_part}-{version}.dist-info/RECORD", "")
        zf.writestr(f"{name_part}/data.bin", os.urandom(4096))
    return fn, buf.getvalue()


def batch_zip(entries):
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        for name, data in entries:
            zf.writestr(name, data)
    return buf.getvalue()


def main():
    server_dir, port = sys.argv[1], int(sys.argv[2])
    os.makedirs(server_dir, exist_ok=True)
    exe = "/workspace/.venv/bin/devpi-server"
    if not os.path.exists(os.path.join(server_dir, ".nodeinfo")):
        subprocess.run(["/workspace/.venv/bin/devpi-init",
                        "--serverdir", server_dir], check=True)
    proc = subprocess.Popen(
        [exe, "--serverdir", server_dir, "--host", "127.0.0.1",
         "--port", str(port)],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
    try:
        wait_ready(port)
        _, body = http(
            "POST", f"http://127.0.0.1:{port}/+login",
            json.dumps({"user": "root", "password": ""}).encode(),
            {"Content-Type": "application/json", "Accept": "application/json"})
        pw = json.loads(body)["result"]["password"]
        auth = ("Basic " + base64.b64encode(f"root:{pw}".encode()).decode())
        h = {"Accept": "application/json",
             "Content-Type": "application/json", "Authorization": auth}
        code, body = http("PUT", f"http://127.0.0.1:{port}/root/dev",
                          b"{}", h)
        assert code == 200, (code, body)

        entries = [
            wheel_bytes("pkg", "1.0", "py3-none-any"),
            wheel_bytes("pkg", "1.0", "cp311-cp311-linux_x86_64"),
        ]
        # a valid batch publishes
        code, body = http(
            "POST",
            f"http://127.0.0.1:{port}/root/dev/+batch/pkg/1.0",
            batch_zip(entries),
            {"Authorization": auth, "Content-Type": "application/zip",
             "Accept": "application/json"})
        assert code == 201, (code, body)

        # corrupt the outer container -> 415, nothing for pkg 2.0 appears
        code, body = http(
            "POST",
            f"http://127.0.0.1:{port}/root/dev/+batch/pkg/2.0",
            b"not a zip at all",
            {"Authorization": auth, "Content-Type": "application/zip",
             "Accept": "application/json"})
        assert code == 415, (code, body)
        code, body = http(
            "GET",
            f"http://127.0.0.1:{port}/root/dev/+simple/pkg/",
            None, {"Accept": "application/vnd.pypi.simple.v1+json"})
        files = json.loads(body)["files"]
        assert all("1.0" in f["filename"] for f in files), files
        assert len(files) == 2, files

        # a conflict on pkg 1.0 leaves the original two files
        code, body = http(
            "POST",
            f"http://127.0.0.1:{port}/root/dev/+batch/pkg/1.0",
            batch_zip([entries[0]]),  # only one of the two
            {"Authorization": auth, "Content-Type": "application/zip",
             "Accept": "application/json"})
        assert code == 409, (code, body)
        code, body = http(
            "GET",
            f"http://127.0.0.1:{port}/root/dev/+simple/pkg/",
            None, {"Accept": "application/vnd.pypi.simple.v1+json"})
        assert len(json.loads(body)["files"]) == 2

        # the server is still healthy and can serve downloads
        url = json.loads(http(
            "GET",
            f"http://127.0.0.1:{port}/root/dev/+simple/pkg/",
            None, {"Accept": "application/vnd.pypi.simple.v1+json"})[1]
        )["files"][0]["url"]
        if url.startswith("/"):
            url = f"http://127.0.0.1:{port}{url}"
        elif not url.startswith("http"):
            base = f"http://127.0.0.1:{port}/root/dev/+simple/pkg/"
            url = urllib.parse.urljoin(base, url)
        code, data = http("GET", url)
        assert code == 200 and len(data) > 0
        print("HTTP rollback/conflict/health checks passed")
        return 0
    finally:
        proc.terminate()
        proc.wait(timeout=20)


if __name__ == "__main__":
    sys.exit(main())
