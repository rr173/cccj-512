import os, sys, zipfile
src, dst = sys.argv[1], sys.argv[2]
with zipfile.ZipFile(os.path.join(src, "batch.zip")) as zin, \
     zipfile.ZipFile(dst, "w", zipfile.ZIP_DEFLATED) as zout:
    for info in zin.infolist():
        zout.writestr(info.filename, zin.read(info.filename),
                      compress_type=zipfile.ZIP_DEFLATED)
print("deflate zip:", os.path.getsize(dst))
