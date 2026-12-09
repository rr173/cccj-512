"""Tests for the atomic batch wheel upload endpoint."""

from bs4 import BeautifulSoup
from devpi_server.batch import parse_wheel_filename
from io import BytesIO
from zipfile import ZIP_DEFLATED
from zipfile import ZIP_STORED
from zipfile import ZipFile
from zipfile import ZipInfo
import hashlib
import pytest


pytestmark = [pytest.mark.notransaction]


BATCH_PATH = "/%s/+batch/%s/%s"


def make_wheel(
    project,
    version,
    platform_tag="py3-none-any",
    *,
    metadata_name=None,
    metadata_version=None,
    extra_files=None,
    payload=None,
    compress_type=ZIP_DEFLATED,
    bad_crc_member=None,
    truncate=False,
):
    """Build the raw bytes of a syntactically valid wheel."""
    name_part = str(project).replace("-", "_")
    filename = f"{name_part}-{version}-{platform_tag}.whl"
    distinfo = f"{name_part}-{version}.dist-info"
    meta_name = metadata_name if metadata_name is not None else str(project)
    meta_version = metadata_version if metadata_version is not None else str(version)
    content = {
        f"{distinfo}/METADATA": (
            f"Metadata-Version: 2.1\nName: {meta_name}\nVersion: {meta_version}\n"
        ),
        f"{distinfo}/WHEEL": (
            "Wheel-Version: 1.0\nGenerator: test\nRoot-Is-Purelib: true\n"
            f"Tag: {platform_tag}\n"
        ),
        f"{distinfo}/RECORD": "",
    }
    if payload is not None:
        content[f"{name_part}/__init__.py"] = payload
    if extra_files:
        content.update(extra_files)
    buf = BytesIO()
    with ZipFile(buf, "w") as zf:
        for name, data in content.items():
            info = ZipInfo(name)
            info.compress_type = compress_type
            if isinstance(data, str):
                data = data.encode()
            zf.writestr(info, data)
        if bad_crc_member is not None:
            info = ZipInfo(bad_crc_member)
            info.compress_type = ZIP_STORED
            zf.writestr(info, b"good content")
    raw = buf.getvalue()
    if bad_crc_member is not None:
        # corrupt one byte inside the member data while keeping the ZIP
        # structure itself intact, so the CRC check must fail
        idx = raw.find(b"good content")
        assert idx >= 0
        raw = raw[:idx] + b"X" + raw[idx + 1 :]
    if truncate:
        raw = raw[:-32]
    return filename, raw


def make_batch_zip(entries, *, compress_type=ZIP_DEFLATED, raw_entries=None):
    """entries: list of (filename, wheel_bytes)."""
    buf = BytesIO()
    with ZipFile(buf, "w") as zf:
        for name, data in entries:
            info = ZipInfo(name)
            info.compress_type = compress_type
            zf.writestr(info, data)
        if raw_entries:
            for name, data in raw_entries:
                info = ZipInfo(name)
                info.compress_type = ZIP_STORED
                zf.writestr(info, data)
    return buf.getvalue()


def batch_url(mapp, project, version, indexname=None):
    indexname = mapp._getindexname(indexname)
    return BATCH_PATH % (indexname, project, version)


def post_batch(
    testapp,
    mapp,
    project,
    version,
    body,
    *,
    code=200,
    content_type="application/zip",
    indexname=None,
):
    url = batch_url(mapp, project, version, indexname=indexname)
    return testapp.post(
        url,
        params=body,
        content_type=content_type,
        headers={"Accept": "application/json"},
        expect_errors=code >= 300,
    )


def errmsg(response):
    """Extract the human readable error text from any devpi error response."""
    data = response.json
    if "message" in data and data["message"].strip():
        return data["message"]
    return data.get("title", "")


@pytest.fixture
def batch_mapp(mapp):
    mapp.create_and_login_user("user1", "1")
    mapp.create_index("dev")
    return mapp


class TestParseWheelFilename:
    @pytest.mark.parametrize(
        "filename",
        [
            "pkg-1.0-py3-none-any.whl",
            "pkg-1.0.0-cp311-cp311-manylinux_1_2_x86_64.whl",
            "my_pkg-2.3.4-1-py2.py3-none-any.whl",
        ],
    )
    def test_valid(self, filename):
        name, version = parse_wheel_filename(filename)
        assert name
        assert version

    @pytest.mark.parametrize(
        "filename",
        [
            "pkg-1.0.tar.gz",
            "pkg-1.0.whl",
            "not-a-wheel.txt",
            "pkg.whl",
        ],
    )
    def test_invalid(self, filename):
        from devpi_server.batch import BatchWheelError

        with pytest.raises(BatchWheelError):
            parse_wheel_filename(filename)


class TestBatchUpload:
    def test_simple_publish_and_download(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", "py3-none-any")
        f2, w2 = make_wheel("pkg", "1.0", "cp311-cp311-linux_x86_64")
        body = make_batch_zip([(f1, w1), (f2, w2)])
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=201)
        assert r.json["type"] == "wheelbatch"
        assert r.json["result"]["created"] is True
        assert sorted(r.json["result"]["files"]) == sorted([f1, f2])

        # both files appear on the simple page together
        simple = batch_mapp.get_simple("pkg")
        links = getlinks(simple.body)
        hrefs = sorted(x.get("href").split("#")[0].rsplit("/", 1)[-1] for x in links)
        assert hrefs == sorted([f1, f2])

        # downloads return the exact original bytes
        for filename, raw in ((f1, w1), (f2, w2)):
            paths = batch_mapp.get_release_paths("pkg")
            url = next(u for u in paths if u.endswith(filename))
            got = batch_mapp.downloadrelease(200, url)
            assert got == raw
            assert hashlib.sha256(raw).hexdigest() == hashlib.sha256(got).hexdigest()

    def test_stored_compression_supported(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", "py3-none-any", compress_type=ZIP_STORED)
        body = make_batch_zip([(f1, w1)], compress_type=ZIP_STORED)
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=201)
        assert r.json["result"]["files"] == [f1]

    def test_simple_empty_before_publish(self, testapp, batch_mapp):
        # no files visible before the batch is published
        r = testapp.get(batch_mapp.api.simpleindex + "pkg/", expect_errors=True)
        assert r.status_code == 404
        f1, w1 = make_wheel("pkg", "1.0")
        post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=201
        )
        simple = batch_mapp.get_simple("pkg")
        assert len(getlinks(simple.body)) == 1

    def test_resend_identical_is_noop(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", "py3-none-any")
        f2, w2 = make_wheel("pkg", "1.0", "cp311-cp311-linux_x86_64")
        body = make_batch_zip([(f1, w1), (f2, w2)])
        first = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=201)
        before = batch_mapp.get_simple("pkg").body
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=200)
        assert r.json["result"]["created"] is False
        after = batch_mapp.get_simple("pkg").body
        assert before == after
        # the resend must not produce a new commit serial
        assert r.headers["X-DEVPI-SERIAL"] == first.headers["X-DEVPI-SERIAL"]

    def test_conflict_different_content(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", payload=b"first")
        post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=201
        )
        # same filename, different bytes
        f2, w2 = make_wheel("pkg", "1.0", payload=b"second-different")
        assert f1 == f2
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f2, w2)]), code=409
        )
        assert "differs" in errmsg(r)
        # the original file is untouched
        paths = batch_mapp.get_release_paths("pkg")
        got = batch_mapp.downloadrelease(200, paths[0])
        assert got == w1

    def test_conflict_different_file_set(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", "py3-none-any")
        f2, w2 = make_wheel("pkg", "1.0", "cp311-cp311-linux_x86_64")
        post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=201
        )
        r = post_batch(
            testapp,
            batch_mapp,
            "pkg",
            "1.0",
            make_batch_zip([(f1, w1), (f2, w2)]),
            code=409,
        )
        assert r.status_code == 409
        # still only the one original file
        simple = batch_mapp.get_simple("pkg")
        assert len(getlinks(simple.body)) == 1

    def test_duplicate_filename_rejected(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0")
        body = make_batch_zip([(f1, w1), (f1, w1)])
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=400)
        assert "duplicate" in errmsg(r).lower()
        # nothing published
        r = testapp.get(batch_mapp.api.simpleindex + "pkg/", expect_errors=True)
        assert r.status_code == 404

    def test_empty_batch_rejected(self, testapp, batch_mapp):
        body = make_batch_zip([])
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=400)
        assert "not contain any" in errmsg(r).lower()

    def test_filename_project_mismatch(self, testapp, batch_mapp):
        f1, w1 = make_wheel("other", "1.0")
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=422
        )
        assert "does not match project" in errmsg(r)

    def test_filename_version_mismatch(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "2.0")
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=422
        )
        assert "does not match version" in errmsg(r)

    def test_metadata_project_mismatch(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", metadata_name="evil")
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=422
        )
        assert "METADATA Name" in errmsg(r)

    def test_metadata_version_mismatch(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", metadata_version="9.9")
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=422
        )
        assert "METADATA Version" in errmsg(r)

    def test_missing_metadata_rejected(self, testapp, batch_mapp):
        # a zip with a .whl name but no dist-info/METADATA
        f1 = "pkg-1.0-py3-none-any.whl"
        wheel = make_batch_zip([("pkg/data.txt", b"hello")])
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, wheel)]), code=422
        )
        assert "METADATA" in errmsg(r)

    def test_non_wheel_entry_rejected(self, testapp, batch_mapp):
        r = post_batch(
            testapp,
            batch_mapp,
            "pkg",
            "1.0",
            make_batch_zip([("pkg-1.0.tar.gz", b"x")]),
            code=400,
        )
        assert "not a wheel" in errmsg(r)

    def test_nested_entry_rejected(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0")
        body = make_batch_zip([(f"subdir/{f1}", w1)])
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=415)
        assert "top-level" in errmsg(r)

    def test_outer_zip_corrupted(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0")
        body = bytearray(make_batch_zip([(f1, w1)]))
        # destroy the End of Central Directory record signature at the end,
        # so the container can no longer be recognized as a ZIP at all
        body[-22:] = b"\x00" * 22
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", bytes(body), code=415)
        assert "valid ZIP" in errmsg(r)

    def test_outer_zip_truncated(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0")
        body = make_batch_zip([(f1, w1)])[:-50]
        r = post_batch(testapp, batch_mapp, "pkg", "1.0", body, code=415)
        assert r.status_code == 415

    def test_not_a_zip(self, testapp, batch_mapp):
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", b"this is definitely not a zip", code=415
        )
        assert r.status_code == 415

    def test_wheel_crc_error_in_last_member(self, testapp, batch_mapp):
        # corruption lives in an unrelated file inside the wheel, the last
        # member read; nothing must be published
        f1, w1 = make_wheel("pkg", "1.0", bad_crc_member="pkg/data.bin")
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=422
        )
        assert "CRC" in errmsg(r)
        r = testapp.get(batch_mapp.api.simpleindex + "pkg/", expect_errors=True)
        assert r.status_code == 404

    def test_wheel_truncated(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0", truncate=True)
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=422
        )
        assert r.status_code == 422

    def test_failed_upload_does_not_poison_process(self, testapp, batch_mapp):
        # after an error the same process can still publish a valid batch
        bad = make_wheel("pkg", "1.0", bad_crc_member="pkg/x.bin")
        post_batch(testapp, batch_mapp, "pkg", "1.0", make_batch_zip([bad]), code=422)
        f1, w1 = make_wheel("pkg", "1.0")
        post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=201
        )
        paths = batch_mapp.get_release_paths("pkg")
        assert batch_mapp.downloadrelease(200, paths[0]) == w1

    def test_requires_upload_permission(self, testapp, mapp):
        mapp.create_and_login_user("owner", "1")
        mapp.create_index("locked", indexconfig=dict(acl_upload=["owner"]))
        # a different, unprivileged user
        mapp.create_user("user2", "2")
        mapp.login("user2", "2")
        f1, w1 = make_wheel("pkg", "1.0")
        r = post_batch(
            testapp,
            mapp,
            "pkg",
            "1.0",
            make_batch_zip([(f1, w1)]),
            code=403,
            indexname="owner/locked",
        )
        assert r.status_code == 403

    def test_normalized_project_name(self, testapp, batch_mapp):
        # the URL uses an irregular name, storage uses the normalized one
        f1, w1 = make_wheel("My_Pkg", "1.0")
        post_batch(
            testapp, batch_mapp, "My.Pkg", "1.0", make_batch_zip([(f1, w1)]), code=201
        )
        # the simple index serves the project under its normalized name
        simple = batch_mapp.get_simple("my-pkg")
        assert len(getlinks(simple.body)) == 1

    def test_single_file_upload_still_works(self, testapp, batch_mapp):
        # legacy pypi submit semantics are unchanged
        f1, w1 = make_wheel("pkg", "1.0")
        batch_mapp.upload_file_pypi(f1, w1, "pkg", "1.0", register=True)
        simple = batch_mapp.get_simple("pkg")
        assert len(getlinks(simple.body)) == 1

    def test_mirror_index_rejected(self, testapp, mapp, simpypi):
        mapp.login_root()
        mapp.create_index(
            "mir",
            indexconfig=dict(
                type="mirror", mirror_url=simpypi.simpleurl, mirror_cache_expiry=0
            ),
        )
        f1, w1 = make_wheel("pkg", "1.0")
        r = post_batch(
            testapp,
            mapp,
            "pkg",
            "1.0",
            make_batch_zip([(f1, w1)]),
            code=404,
            indexname="root/mir",
        )
        assert r.status_code == 404

    def test_json_simple_has_hashes(self, testapp, batch_mapp):
        f1, w1 = make_wheel("pkg", "1.0")
        post_batch(
            testapp, batch_mapp, "pkg", "1.0", make_batch_zip([(f1, w1)]), code=201
        )
        r = testapp.get(
            batch_mapp.api.simpleindex + "pkg/",
            headers={"Accept": "application/vnd.pypi.simple.v1+json"},
        )
        data = r.json
        assert len(data["files"]) == 1
        entry = data["files"][0]
        assert entry["filename"] == f1
        assert entry["hashes"]["sha256"] == hashlib.sha256(w1).hexdigest()

    def test_unsupported_content_type(self, testapp, batch_mapp):
        r = post_batch(
            testapp, batch_mapp, "pkg", "1.0", b"x", code=415, content_type="text/plain"
        )
        assert "application/zip" in errmsg(r)

    def test_endpoint_listed_in_index_api(self, testapp, batch_mapp):
        data = batch_mapp.getjson("/user1/dev/+api")["result"]
        assert data["wheelbatch"].endswith("/user1/dev/+batch/{project}/{version}")

    def test_no_endpoint_on_mirror_api(self, testapp, mapp, simpypi):
        mapp.login_root()
        mapp.create_index(
            "mir",
            indexconfig=dict(
                type="mirror", mirror_url=simpypi.simpleurl, mirror_cache_expiry=0
            ),
        )
        data = mapp.getjson("/root/mir/+api")["result"]
        assert "wheelbatch" not in data
        assert "pypisubmit" not in data


def getlinks(text):
    return BeautifulSoup(text, "html.parser").find_all("a")


class TestBatchConcurrency:
    def test_two_batches_to_empty_version(self, testapp, batch_mapp):
        import threading

        # two distinct, valid batches for the same empty version
        fa, wa = make_wheel("pkg", "1.0", "py3-none-any")
        fb, wb = make_wheel("pkg", "1.0", "cp311-cp311-linux_x86_64")
        body_a = make_batch_zip([(fa, wa)])
        body_b = make_batch_zip([(fb, wb)])
        url = batch_url(batch_mapp, "pkg", "1.0")
        results = []
        errors = []
        barrier = threading.Barrier(2)

        def send(body):
            try:
                barrier.wait()
                r = testapp.post(
                    url,
                    params=body,
                    content_type="application/zip",
                    headers={"Accept": "application/json"},
                    expect_errors=True,
                )
                results.append((r.status_code, r.json))
            except BaseException as e:  # pragma: no cover - debugging
                errors.append(e)

        t1 = threading.Thread(target=send, args=(body_a,))
        t2 = threading.Thread(target=send, args=(body_b,))
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        assert not errors, errors
        statuses = sorted(code for code, _ in results)
        # exactly one batch wins (201), the other sees a conflict (409)
        assert statuses == [201, 409], statuses

        # the stored files all belong to the single winning batch
        simple = batch_mapp.get_simple("pkg")
        names = sorted(
            x.get("href").split("#")[0].rsplit("/", 1)[-1]
            for x in getlinks(simple.body)
        )
        assert names in ([fa], [fb]), names

    def test_unrelated_batches_both_publish(self, testapp, batch_mapp):
        import threading

        fa, wa = make_wheel("pkg-a", "1.0", "py3-none-any")
        fb, wb = make_wheel("pkg-b", "1.0", "py3-none-any")
        url_a = batch_url(batch_mapp, "pkg-a", "1.0")
        url_b = batch_url(batch_mapp, "pkg-b", "1.0")
        body_a = make_batch_zip([(fa, wa)])
        body_b = make_batch_zip([(fb, wb)])
        statuses = []
        errors = []
        barrier = threading.Barrier(2)

        def send(url, body):
            try:
                barrier.wait()
                r = testapp.post(
                    url,
                    params=body,
                    content_type="application/zip",
                    headers={"Accept": "application/json"},
                    expect_errors=True,
                )
                statuses.append(r.status_code)
            except BaseException as e:  # pragma: no cover - debugging
                errors.append(e)

        t1 = threading.Thread(target=send, args=(url_a, body_a))
        t2 = threading.Thread(target=send, args=(url_b, body_b))
        t1.start()
        t2.start()
        t1.join()
        t2.join()
        assert not errors, errors
        assert sorted(statuses) == [201, 201]
        assert len(getlinks(batch_mapp.get_simple("pkg-a").body)) == 1
        assert len(getlinks(batch_mapp.get_simple("pkg-b").body)) == 1

    def test_repeated_same_target_only_one_wins(self, testapp, batch_mapp):
        import threading

        # many distinct batches racing for one empty version
        tags = [
            "py3-none-any",
            "cp310-cp310-linux_x86_64",
            "cp311-cp311-linux_x86_64",
            "cp312-cp312-linux_x86_64",
        ]
        bodies = []
        for tag in tags:
            name, raw = make_wheel("race", "1.0", tag)
            bodies.append((name, make_batch_zip([(name, raw)])))
        url = batch_url(batch_mapp, "race", "1.0")
        statuses = []
        errors = []
        barrier = threading.Barrier(len(tags))

        def send(body):
            try:
                barrier.wait()
                r = testapp.post(
                    url,
                    params=body,
                    content_type="application/zip",
                    headers={"Accept": "application/json"},
                    expect_errors=True,
                )
                statuses.append(r.status_code)
            except BaseException as e:  # pragma: no cover - debugging
                errors.append(e)

        threads = [threading.Thread(target=send, args=(b,)) for _, b in bodies]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
        assert not errors, errors
        assert statuses.count(201) == 1, statuses
        assert statuses.count(409) == len(tags) - 1, statuses
        # exactly one file set is stored
        names = [
            x.get("href").split("#")[0].rsplit("/", 1)[-1]
            for x in getlinks(batch_mapp.get_simple("race").body)
        ]
        assert len(names) == 1
        assert names[0] in {n for n, _ in bodies}
