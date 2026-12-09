"""
Atomic batch upload of all wheels of one project version.

A CI build produces wheels for several platforms.  Uploading them one by one
exposes partial releases on the simple index.  The entry point in this module
accepts a single ZIP which contains the complete, immutable set of wheel
files for one project/version and either publishes the whole set in one
transaction or rejects the request without leaving any trace.

The outer ZIP and every contained wheel are streamed to temporary files on
disk, so large builds only keep small chunks in memory.
"""

from __future__ import annotations

from .compat import SpooledTemporaryFile
from .filestore import Digests
from .filestore import RunningHashes
from .model import Rel
from .normalized import normalize_name
from contextlib import suppress
from devpi_common.types import ensure_unicode
from devpi_common.validation import normalize_name as normalize_name_common
from pathlib import PurePosixPath
from typing import TYPE_CHECKING
from zipfile import BadZipFile
from zipfile import ZIP_DEFLATED
from zipfile import ZIP_STORED
from zipfile import ZipFile
import re
import shutil
import tempfile
import zlib


if TYPE_CHECKING:
    from .model import ELink
    from .model import PrivateStage
    from .normalized import NormalizedName
    from collections.abc import Iterable
    from typing import IO
    from zipfile import ZipInfo


# a wheel is spooled to disk once it exceeds this many bytes
WHEEL_SPOOL_MAX_SIZE = 8 * 1024 * 1024
# the outer request body is spooled to disk once it exceeds this many bytes
ZIP_SPOOL_MAX_SIZE = 8 * 1024 * 1024
# never keep more than this many bytes of decompressed data in memory at once
COPY_CHUNK_SIZE = 1024 * 1024

# PEP 427 wheel filename:
# {distribution}-{version}(-{build tag})?-{python}-{abi}-{platform}.whl
# distribution and version are PEP 427 escaped runs (no bare dashes)
_WHEEL_NAME_RE = re.compile(
    r"^(?P<name>[A-Za-z0-9_.-]+?)-(?P<version>[^-]+(?:\.[^-]+)*)"
    r"(?:-(?P<build>\d[^-]*))?"
    r"-(?P<pyver>[^-]+)-(?P<abi>[^-]+)-(?P<plat>[^-]+)\.whl$"
)
_ESCAPE_RE = re.compile(r"[^\w\d.]+", re.UNICODE)

# every failure while reading or verifying a (outer or inner) ZIP
_ZIP_READ_ERRORS = (BadZipFile, RuntimeError, OSError, zlib.error)


class BatchError(Exception):
    """Base class for batch upload failures which map to a 4xx response."""

    code = 400


class BatchBadRequest(BatchError):
    """The request itself is malformed (parameters, content type, ...)."""

    code = 400


class BatchArchiveError(BatchError):
    """The outer ZIP container is structurally invalid."""

    code = 415


class BatchWheelError(BatchError):
    """A wheel inside the batch is invalid or does not match the request."""

    code = 422


class BatchChecksumError(BatchError):
    """An integrity check (CRC or message digest) failed."""

    code = 422


class BatchConflict(BatchError):
    """The version already exists with a different set of files."""

    code = 409


class BatchEmpty(BatchError):
    """The submitted ZIP did not contain any wheel files."""

    code = 400


def parse_wheel_filename(filename: str) -> tuple[str, str]:
    """Validate a PEP 427 wheel filename and return (name, version)."""
    match = _WHEEL_NAME_RE.match(filename)
    if match is None:
        raise BatchWheelError(f"{filename!r} is not a valid PEP 427 wheel filename")
    return match.group("name"), match.group("version")


def _escaped_version(version: str) -> str:
    return _ESCAPE_RE.sub("_", version)


def _spooled_file(max_size: int, tmpdir: str) -> SpooledTemporaryFile:
    return SpooledTemporaryFile(max_size=max_size, dir=tmpdir)


class PreparedWheel:
    """A fully validated wheel, staged on disk and ready for publication."""

    __slots__ = ("basename", "hashes", "size", "tmpfile")

    def __init__(
        self,
        basename: str,
        tmpfile: SpooledTemporaryFile,
        hashes: Digests,
        size: int,
    ) -> None:
        self.basename = basename
        self.tmpfile = tmpfile
        self.hashes = hashes
        self.size = size

    def close(self) -> None:
        self.tmpfile.close()


def _check_wheel_identity(
    basename: str,
    project: NormalizedName,
    version: str,
) -> None:
    wheel_name, wheel_version = parse_wheel_filename(basename)
    if normalize_name(wheel_name) != normalize_name(project):
        raise BatchWheelError(
            f"wheel filename {basename!r} does not match project {project.original!r}"
        )
    if wheel_version != version and _escaped_version(version) != wheel_version:
        raise BatchWheelError(
            f"wheel filename {basename!r} does not match version {version!r}"
        )


def _read_core_metadata(zf: ZipFile, basename: str) -> bytes:
    """Return the core METADATA of a wheel or raise."""
    metadata_name = None
    for info in zf.infolist():
        if info.is_dir():
            continue
        parts = PurePosixPath(info.filename).parts
        if (
            len(parts) == 2
            and parts[0].endswith(".dist-info")
            and parts[1] == "METADATA"
        ):
            metadata_name = info.filename
            break
    if metadata_name is None:
        raise BatchWheelError(
            f"wheel {basename!r} does not contain a .dist-info/METADATA file"
        )
    try:
        return zf.read(metadata_name)
    except _ZIP_READ_ERRORS as e:
        raise BatchChecksumError(
            f"could not read METADATA from wheel {basename!r}: {e}"
        ) from e


def _parse_metadata_identity(
    metadata: bytes,
    basename: str,
    project: NormalizedName,
    version: str,
) -> None:
    name: str | None = None
    meta_version: str | None = None
    # core metadata is an RFC822 style header block, read the headers only
    for raw_line in metadata.split(b"\n"):
        line = raw_line.rstrip(b"\r")
        if not line:
            break
        if b":" not in line:
            continue
        header, _, value = line.partition(b":")
        header_name = header.strip().lower()
        header_value = value.strip().decode("utf-8", "replace")
        if header_name == b"name":
            name = header_value
        elif header_name == b"version":
            meta_version = header_value
    if not name or not meta_version:
        raise BatchWheelError(f"METADATA of wheel {basename!r} is missing Name/Version")
    if normalize_name_common(name) != normalize_name_common(project):
        raise BatchWheelError(
            f"METADATA Name {name!r} in wheel {basename!r} does not match "
            f"project {project.original!r}"
        )
    if meta_version != version:
        raise BatchWheelError(
            f"METADATA Version {meta_version!r} in wheel {basename!r} does "
            f"not match version {version!r}"
        )


def _verify_wheel(
    tmpfile: SpooledTemporaryFile,
    basename: str,
    project: NormalizedName,
    version: str,
) -> None:
    """Run all structural and identity checks on a staged wheel."""
    tmpfile.seek(0)
    try:
        with ZipFile(tmpfile) as zf:
            # testzip reads every member and verifies its CRC, so truncated
            # data or a corrupted member (even the last, unrelated one) is
            # detected here, before anything is published.
            badname = zf.testzip()
            if badname is not None:
                raise BatchChecksumError(
                    f"CRC or size error in member {badname!r} of wheel {basename!r}"
                )
            metadata = _read_core_metadata(zf, basename)
    except BatchError:
        raise
    except BadZipFile as e:
        raise BatchWheelError(
            f"wheel {basename!r} is not a valid ZIP archive: {e}"
        ) from e
    except _ZIP_READ_ERRORS as e:
        raise BatchChecksumError(
            f"wheel {basename!r} is corrupted or truncated: {e}"
        ) from e
    _parse_metadata_identity(metadata, basename, project, version)
    tmpfile.seek(0)


def _stream_member_to_tmpfile(
    zf: ZipFile,
    info: ZipInfo,
    arcname: str,
    tmpfile: SpooledTemporaryFile,
    running: RunningHashes,
) -> int:
    """Decompress one outer-ZIP member into tmpfile while hashing it."""
    try:
        member = zf.open(info, "r")
    except _ZIP_READ_ERRORS as e:
        raise BatchChecksumError(
            f"could not read {arcname!r} from batch ZIP: {e}"
        ) from e
    size = 0
    with member:
        while True:
            try:
                chunk = member.read(COPY_CHUNK_SIZE)
            except _ZIP_READ_ERRORS as e:
                raise BatchChecksumError(
                    f"batch entry {arcname!r} is corrupted or truncated: {e}"
                ) from e
            if not chunk:
                break
            size += len(chunk)
            tmpfile.write(chunk)
            running.update(chunk)
    return size


def _ensure_member_complete(arcname: str, expected_size: int, size: int) -> None:
    if size != expected_size:
        raise BatchChecksumError(
            f"truncated batch entry {arcname!r}: expected "
            f"{expected_size} bytes, got {size}"
        )


def _prepare_wheels(
    outer: SpooledTemporaryFile,
    project: NormalizedName,
    version: str,
    tmpdir: str,
) -> list[PreparedWheel]:
    """Extract and validate every wheel of the outer ZIP onto disk."""
    outer.seek(0)
    try:
        zf = ZipFile(outer)
    except BadZipFile as e:
        raise BatchArchiveError(f"uploaded file is not a valid ZIP: {e}") from e
    prepared: list[PreparedWheel] = []
    seen: set[str] = set()
    with zf:
        infolist = zf.infolist()
        if not infolist:
            raise BatchEmpty("the uploaded ZIP does not contain any files")
        for info in infolist:
            if info.is_dir():
                continue
            arcname = info.filename
            if info.compress_type not in (ZIP_STORED, ZIP_DEFLATED):
                raise BatchArchiveError(
                    f"unsupported compression method for {arcname!r}, only "
                    "stored and deflate entries are allowed"
                )
            # reject absolute paths and any traversal, wheels must be plain
            # files at the top level of the batch
            if "/" in arcname or "\\" in arcname:
                raise BatchArchiveError(
                    f"batch entries must be top-level files, got {arcname!r}"
                )
            if not arcname.lower().endswith(".whl"):
                raise BatchBadRequest(
                    f"batch entry {arcname!r} is not a wheel (.whl) file"
                )
            basename = ensure_unicode(arcname)
            if basename in seen:
                raise BatchBadRequest(
                    f"duplicate wheel filename in batch: {basename!r}"
                )
            seen.add(basename)
            _check_wheel_identity(basename, project, version)
            tmpfile = _spooled_file(WHEEL_SPOOL_MAX_SIZE, tmpdir)
            running = RunningHashes("sha256")
            try:
                size = _stream_member_to_tmpfile(zf, info, arcname, tmpfile, running)
                _ensure_member_complete(arcname, info.file_size, size)
                hashes = running.digests
                _verify_wheel(tmpfile, basename, project, version)
            except BaseException:
                tmpfile.close()
                raise
            prepared.append(PreparedWheel(basename, tmpfile, hashes, size))
    if not prepared:
        raise BatchEmpty("the uploaded ZIP does not contain any wheel files")
    return prepared


def _cleanup_prepared(prepared: Iterable[PreparedWheel]) -> None:
    for wheel in prepared:
        with suppress(Exception):
            wheel.close()


def stage_batch_to_tempdir(
    request_body: IO[bytes],
    project: NormalizedName,
    version: str,
    base_tmpdir: str,
) -> tuple[str, list[PreparedWheel]]:
    """Spool the request body to a private temp dir and validate all wheels.

    Nothing in the keyfs/filestore is touched here, so a failure leaves no
    trace behind.  Returns the temp dir path and the prepared wheels.
    Callers must remove the temp dir (and close the wheels) when finished.
    """
    tmpdir = tempfile.mkdtemp(prefix="devpi-batch-", dir=base_tmpdir)
    outer = _spooled_file(ZIP_SPOOL_MAX_SIZE, tmpdir)
    try:
        while True:
            chunk = request_body.read(COPY_CHUNK_SIZE)
            if not chunk:
                break
            outer.write(chunk)
        prepared = _prepare_wheels(outer, project, version, tmpdir)
    except BaseException:
        outer.close()
        _remove_tempdir(tmpdir)
        raise
    else:
        outer.close()
    return tmpdir, prepared


def _remove_tempdir(tmpdir: str) -> None:
    with suppress(FileNotFoundError):
        shutil.rmtree(tmpdir, ignore_errors=True)


def _existing_releasefiles(
    stage: PrivateStage, project: NormalizedName, version: str
) -> list[ELink]:
    if not stage.get_versiondata_perstage(project, version):
        return []
    linkstore = stage.get_linkstore_perstage(project, version)
    return linkstore.get_links(rel=Rel.ReleaseFile)


def _check_existing(
    stage: PrivateStage,
    project: NormalizedName,
    version: str,
    prepared: list[PreparedWheel],
) -> bool:
    """Compare the batch against an existing version.

    Returns True if the version has no release files yet (a new publish is
    allowed).  Returns False without changes if the existing release file set
    is exactly the same set of filenames and digests (a resend of the same
    release).  Raises BatchConflict on any difference.
    """
    existing = _existing_releasefiles(stage, project, version)
    if not existing:
        return True
    new_map = {wheel.basename: wheel.hashes for wheel in prepared}
    if len(existing) != len(new_map):
        raise BatchConflict(
            f"version {project}-{version} already exists with "
            f"{len(existing)} release file(s), batch has {len(new_map)}"
        )
    existing_map = {link.basename: link.hashes for link in existing}
    if set(existing_map) != set(new_map):
        raise BatchConflict(
            f"version {project}-{version} already exists with a different "
            "set of wheel filenames"
        )
    for basename, hashes in new_map.items():
        digest = hashes["sha256"]
        stored_digest = existing_map[basename].get("sha256")
        if stored_digest is None:
            raise BatchConflict(
                f"existing file {basename!r} has no sha256 digest to compare against"
            )
        if stored_digest != digest:
            raise BatchConflict(
                f"content of {basename!r} differs from the already stored release file"
            )
    # identical resend of the same release, nothing to do
    return False


def publish_batch(
    stage: PrivateStage,
    project: NormalizedName,
    version: str,
    prepared: list[PreparedWheel],
    authenticated_userid: str | None,
) -> tuple[bool, list[ELink]]:
    """Publish prepared wheels atomically.

    Must run inside a keyfs write transaction while holding the batch lock
    of the xom.  Returns ``(created, links)`` where ``created`` is False for
    an identical resend of an already stored release.
    """
    is_new = _check_existing(stage, project, version, prepared)
    if not is_new:
        return False, _existing_releasefiles(stage, project, version)
    # register the version metadata first, store_releasefile requires it
    stage.set_versiondata({"name": project.original, "version": version})
    links: list[ELink] = []
    for wheel in prepared:
        wheel.tmpfile.seek(0)
        link = stage.store_releasefile(
            project,
            version,
            wheel.basename,
            wheel.tmpfile,
            hashes=Digests(wheel.hashes),
        )
        link.add_log("batch-upload", authenticated_userid, dst=stage.name)
        links.append(link)
    return True, links
