"""Generate the 384 MiB / 8-wheel scenario described in the contract.

Run with -I and pass the output directory as an argument.
"""
import hashlib
import os
import sys
import zipfile
from io import BytesIO

WHEEL_SIZE = 48 * 1024 * 1024


def make_wheel(project, version, tag, payload):
    name_part = project.replace("-", "_")
    filename = f"{name_part}-{version}-{tag}.whl"
    distinfo = f"{name_part}-{version}.dist-info"
    buf = BytesIO()
    with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(
            f"{distinfo}/METADATA",
            "Metadata-Version: 2.1\n"
            f"Name: {project}\n"
            f"Version: {version}\n")
        zf.writestr(f"{distinfo}/WHEEL", "Wheel-Version: 1.0\n")
        zf.writestr(f"{distinfo}/RECORD", "")
        info = zipfile.ZipInfo(f"{name_part}/data.bin")
        info.compress_type = zipfile.ZIP_STORED
        zf.writestr(info, payload)
    return filename, buf.getvalue()


def main(outdir):
    os.makedirs(outdir, exist_ok=True)
    tags = [
        "cp39-cp39-manylinux_2_17_x86_64",
        "cp310-cp310-manylinux_2_17_x86_64",
        "cp311-cp311-manylinux_2_17_x86_64",
        "cp312-cp312-manylinux_2_17_x86_64",
        "cp313-cp313-manylinux_2_17_x86_64",
        "py3-none-any",
        "cp311-cp311-musllinux_1_1_x86_64",
        "cp312-cp312-musllinux_1_1_x86_64",
    ]
    wheel_specs = []
    total = 0
    for tag in tags:
        # genuinely incompressible random payload of exactly 48 MiB
        payload = os.urandom(WHEEL_SIZE)
        filename, raw = make_wheel("bigpkg", "1.0", tag, payload)
        with open(os.path.join(outdir, filename), "wb") as f:
            f.write(raw)
        wheel_specs.append((filename, hashlib.sha256(raw).hexdigest()))
        total += len(raw)
    zippath = os.path.join(outdir, "batch.zip")
    with zipfile.ZipFile(zippath, "w", zipfile.ZIP_STORED) as zf:
        for filename, _ in wheel_specs:
            zf.write(os.path.join(outdir, filename), filename)
    with open(os.path.join(outdir, "expected.txt"), "w") as f:
        for filename, digest in wheel_specs:
            f.write(f"{filename}  {digest}\n")
    print("wheel bytes:", total)
    print("zip bytes:", os.path.getsize(zippath))


if __name__ == "__main__":
    main(sys.argv[1])
