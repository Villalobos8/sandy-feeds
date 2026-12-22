"""Unit test for .github/scripts/r2sync.py against an in-memory fake bucket (no network, no boto3).
    python tests/r2sync_test.py         prints PASS / FAIL lines; exit code = number of failures
"""
import os as _os, sys as _sys; _sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__))); from paths import *  # repo-relative paths (tests/paths.py)
import base64, contextlib, hashlib, io, json, os, shutil, sys
sys.path.insert(0, REPO + "/.github/scripts")
import r2sync as R

failures = 0
def check(name, cond, detail=""):
    global failures
    print(("PASS " if cond else "FAIL ") + name + ("" if cond else f"  ({detail})"))
    failures += 0 if cond else 1


class FakeError(Exception):
    def __init__(self, code):
        super().__init__(f"error at https://secret-account.r2.cloudflarestorage.com: {code}")
        self.response = {"Error": {"Code": code}}


class FakeBucket:
    """The S3 calls r2sync makes, kept in a dict. Verifies ChecksumSHA256 the way R2 does."""
    def __init__(self, page=1000):
        self.objects, self.page, self.calls = {}, page, {"put": 0, "delete": 0, "get": 0, "list": 0}
        self.fail_put = set(); self.fail_delete = set()

    def put_object(self, Bucket, Key, Body, ContentType, ChecksumSHA256):
        self.calls["put"] += 1
        if Key in self.fail_put:
            raise FakeError("InternalError")
        if base64.b64encode(hashlib.sha256(Body).digest()).decode() != ChecksumSHA256:
            raise FakeError("BadDigest")
        self.objects[Key] = (bytes(Body), ContentType)

    def get_object(self, Bucket, Key):
        self.calls["get"] += 1
        if Key not in self.objects:
            raise FakeError("NoSuchKey")
        return {"Body": io.BytesIO(self.objects[Key][0])}

    def list_objects_v2(self, Bucket, Prefix, ContinuationToken=None):
        self.calls["list"] += 1
        keys = sorted(k for k in self.objects if k.startswith(Prefix))
        start = int(ContinuationToken or 0)
        chunk = keys[start:start + self.page]
        more = start + self.page < len(keys)
        r = {"Contents": [{"Key": k} for k in chunk], "IsTruncated": more}
        if more:
            r["NextContinuationToken"] = str(start + self.page)
        return r

    def delete_objects(self, Bucket, Delete):
        self.calls["delete"] += 1
        assert len(Delete["Objects"]) <= 1000
        errs = []
        for o in Delete["Objects"]:
            if o["Key"] in self.fail_delete:
                errs.append({"Key": o["Key"], "Code": "AccessDenied"})
            else:
                self.objects.pop(o["Key"], None)
        return {"Errors": errs} if errs else {}

    def manifest(self, prefix):
        return json.loads(self.objects[f"{prefix}/manifest.json"][0])["files"]


ROOT = OUT + "/r2sync"
def write(rel, text):
    p = os.path.join(ROOT, rel); os.makedirs(os.path.dirname(p), exist_ok=True)
    with open(p, "w", encoding="utf-8", newline="\n") as f:
        f.write(text)

def quiet(fn, *a, **kw):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        r = fn(*a, **kw)
    return r, buf.getvalue()

shutil.rmtree(ROOT, ignore_errors=True)
write("a.json", '{"a":1}'); write("edgar/b.json", '{"b":2}'); write("13f/q.json.gz", "gz")
os.makedirs(ROOT + "/.git", exist_ok=True); write(".git/HEAD", "ref")

# 1. first run: no manifest -> everything uploaded, manifest written, .git skipped
b = FakeBucket()
c, _ = quiet(R.sync, b, "bk", "data", ROOT)
check("first run uploads all files", c["uploaded"] == 3 and c["failed"] == 0 and c["first"], c)
check("objects keyed under the prefix", set(b.objects) == {"data/a.json", "data/edgar/b.json", "data/13f/q.json.gz", "data/manifest.json"}, sorted(b.objects))
check(".git is not uploaded", not any(".git" in k for k in b.objects))
check("manifest holds SHA-256 of each file", b.manifest("data") == {"a.json": hashlib.sha256(b'{"a":1}').hexdigest(),
      "edgar/b.json": hashlib.sha256(b'{"b":2}').hexdigest(), "13f/q.json.gz": hashlib.sha256(b"gz").hexdigest()})
check("content types", b.objects["data/a.json"][1].startswith("application/json") and b.objects["data/13f/q.json.gz"][1] == "application/gzip")

# 2. nothing changed -> no uploads (only the manifest is rewritten)
b.calls["put"] = 0
c, _ = quiet(R.sync, b, "bk", "data", ROOT)
check("unchanged run uploads nothing", c["uploaded"] == 0 and c["unchanged"] == 3 and b.calls["put"] == 1 and not c["first"], (c, b.calls))

# 3. one changed, one new, one removed
write("a.json", '{"a":9}'); write("new.json", "[]"); os.remove(ROOT + "/edgar/b.json")
c, _ = quiet(R.sync, b, "bk", "data", ROOT)
check("changed + new uploaded, removed deleted", (c["uploaded"], c["deleted"], c["unchanged"]) == (2, 1, 1), c)
check("bucket matches folder", b.objects["data/a.json"][0] == b'{"a":9}' and "data/edgar/b.json" not in b.objects and "data/new.json" in b.objects)
check("manifest updated", set(b.manifest("data")) == {"a.json", "new.json", "13f/q.json.gz"})

# 4. a failed upload keeps the old manifest, so the next run retries it
old = b.manifest("data")
write("a.json", '{"a":10}'); b.fail_put = {"data/a.json"}
c, out = quiet(R.sync, b, "bk", "data", ROOT)
check("failed upload counted, manifest untouched", c["failed"] == 1 and b.manifest("data") == old and c["errors"] == {"InternalError": 1}, c)
b.fail_put = set()
c, _ = quiet(R.sync, b, "bk", "data", ROOT)
check("next run retries it", c["uploaded"] == 1 and c["failed"] == 0 and b.objects["data/a.json"][0] == b'{"a":10}', c)

# 5. a failed delete keeps the manifest too
os.remove(ROOT + "/new.json"); b.fail_delete = {"data/new.json"}
c, _ = quiet(R.sync, b, "bk", "data", ROOT)
check("failed delete counted, manifest untouched", c["failed"] == 1 and "new.json" in b.manifest("data"), c)
b.fail_delete = set()
c, _ = quiet(R.sync, b, "bk", "data", ROOT)
check("next run deletes it", c["deleted"] == 1 and "data/new.json" not in b.objects, c)

# 6. prefixes stay apart
c, _ = quiet(R.sync, b, "bk", "data-pos", ROOT)
check("second prefix does not touch the first", c["first"] and "data/a.json" in b.objects and "data-pos/a.json" in b.objects)

# 7. empty or missing folder never empties the bucket
n = len(b.objects)
c, out = quiet(R.sync, b, "bk", "data", OUT + "/r2sync-missing")
check("missing folder: nothing sent or deleted", c.get("skipped") and len(b.objects) == n and "::warning::" in out)

# 8. mass-delete guard
b2 = FakeBucket()
for i in range(30):
    b2.objects[f"data/f{i}.json"] = (b"x", "application/json")
c, out = quiet(R.sync, b2, "bk", "data", ROOT)
check("mass delete stopped", c["failed"] and len(b2.objects) == 30 and c["errors"] == {"mass-delete-guard": 1}, c)

# 9. first run lists existing objects (paged) and removes leftovers
b3 = FakeBucket(page=2)
for k in ["data/old1.json", "data/old2.json", "data/a.json", "other/x.json"]:
    b3.objects[k] = (b"x", "application/json")
c, _ = quiet(R.sync, b3, "bk", "data", ROOT)
check("first run with leftovers: paged list, delete, upload", b3.calls["list"] == 2 and c["deleted"] == 2 and c["uploaded"] == 2
      and "other/x.json" in b3.objects and "data/old1.json" not in b3.objects, (c, b3.calls))

# 10. DeleteObjects batches of at most 1,000 keys
b4 = FakeBucket()
for i in range(2100):
    b4.objects[f"data/x{i}.json"] = (b"x", "application/json")
for i in range(2100):
    b4.objects[f"data/keep{i}.json"] = (b"x", "application/json")
saved = R.MASS_DELETE_SHARE; R.MASS_DELETE_SHARE = 1.0
c, _ = quiet(R.sync, b4, "bk", "data", ROOT)
R.MASS_DELETE_SHARE = saved
check("deletes sent in batches of 1,000", b4.calls["delete"] == 5 and c["deleted"] == 4200 and c["failed"] == 0, (c, b4.calls))

# 11. main(): missing secrets -> skipped with a warning, exit 0; logs never show the endpoint or file names
for k in R.ENV:
    os.environ.pop(k, None)
r, out = quiet(R.main, ["r2sync.py", ROOT, "data"])
check("missing secrets: skip, exit 0", r == 0 and "skipped" in out and "::warning::" in out, out)
r, out = quiet(R.main, ["r2sync.py", ROOT, "../x"])
check("bad prefix refused", r == 1)
os.environ.update({"R2_ACCESS_KEY_ID": "id", "R2_SECRET_ACCESS_KEY": "sk", "R2_ENDPOINT": "https://secret-account.r2.cloudflarestorage.com", "R2_BUCKET": "sandy-data"})
fb = FakeBucket(); fb.fail_put = {"data/a.json"}
saved_mc = R.make_client; R.make_client = lambda: fb
r, out = quiet(R.main, ["r2sync.py", ROOT, "data"])
check("main logs counts and bucket only", r == 1 and "bucket sandy-data" in out and "InternalError x1" in out
      and "secret-account" not in out and "a.json" not in out and "sk" not in out.split(), out)
fb.fail_put = set()
r, out = quiet(R.main, ["r2sync.py", ROOT, "data"])
check("main succeeds, exit 0", r == 0 and "uploaded" in out, out)
def boom():
    raise FakeError("InvalidAccessKeyId")
R.make_client = boom
r, out = quiet(R.main, ["r2sync.py", ROOT, "data"])
check("client error: exit 1, code only", r == 1 and "InvalidAccessKeyId" in out and "secret-account" not in out, out)
# 11b. --get: one object the site wrote (no manifest); absent -> file removed, exit 0; published prefixes refused
fg = FakeBucket(); fg.objects["requests/cover.json"] = (b'{"symbols": [["XETR:SIE", "DE0007236101"]]}', "application/json")
R.make_client = lambda: fg
r, out = quiet(R.main, ["r2sync.py", "--pull", ROOT + "-never", "private"])
check("--pull of a prefix never published: exit 3 (start empty), not 1", r == 3 and "::warning::" not in out, out)
dest = ROOT + "-get.json"
r, out = quiet(R.main, ["r2sync.py", "--get", "requests/cover.json", dest])
check("--get: object written, log without key or contents", r == 0 and open(dest, "rb").read().startswith(b'{"symbols"')
      and "cover" not in out and "SIE" not in out and "got" in out, out)
del fg.objects["requests/cover.json"]
r, out = quiet(R.main, ["r2sync.py", "--get", "requests/cover.json", dest])
check("--get: absent object -> old copy removed, exit 0", r == 0 and not os.path.exists(dest) and "absent" in out, out)
r, out = quiet(R.main, ["r2sync.py", "--get", "data/manifest.json", dest])
check("--get: published prefixes and odd keys refused", r == 1 and quiet(R.main, ["r2sync.py", "--get", "../x", dest])[0] == 1, out)
R.make_client = boom
r, out = quiet(R.main, ["r2sync.py", "--get", "requests/cover.json", dest])
check("--get: client error -> exit 1, code only", r == 1 and "InvalidAccessKeyId" in out and "secret-account" not in out, out)
R.make_client = saved_mc
for k in R.ENV:
    os.environ.pop(k, None)

# 12. --pull: restore every manifest file, checked, all or nothing
shutil.rmtree(ROOT, ignore_errors=True)
write("a.json", '{"a":1}'); write("edgar/b.json", '{"b":2}'); write("13f/q.json.gz", "gz")
bp = FakeBucket()
quiet(R.sync, bp, "bk", "data", ROOT)
DEST = OUT + "/r2sync-pull"
shutil.rmtree(DEST, ignore_errors=True)
c, _ = quiet(R.pull, bp, "bk", "data", DEST)
got = {k: (v[0]) for k, v in R.scan(DEST).items()}
check("pull restores every file, identical", c["restored"] == 3 and c["failed"] == 0 and got == {k: v[0] for k, v in R.scan(ROOT).items()}, (c, got))
check("pull leaves no temporary folder", not os.path.exists(DEST + ".r2pull"))
# a corrupted object: nothing is written
shutil.rmtree(DEST, ignore_errors=True)
bp.objects["data/edgar/b.json"] = (b"tampered", "application/json")
c, _ = quiet(R.pull, bp, "bk", "data", DEST)
check("pull: checksum mismatch -> fails, folder untouched", c["failed"] == 1 and c["restored"] == 0 and not os.path.exists(DEST)
      and c["errors"] == {"checksum-mismatch": 1} and not os.path.exists(DEST + ".r2pull"), c)
# a missing object: nothing is written
bp.objects["data/edgar/b.json"] = (b'{"b":2}', "application/json"); del bp.objects["data/a.json"]
c, _ = quiet(R.pull, bp, "bk", "data", DEST)
check("pull: missing object -> fails, folder untouched", c["failed"] == 1 and not os.path.exists(DEST) and c["errors"] == {"NoSuchKey": 1}, c)
# names that would leave the folder are refused before any download
for evil in ("../escape.json", "/abs.json", "a/../../x.json", "a\\b.json", "C:x.json", "manifest.json", "a//b.json"):
    check("safe_rel refuses " + repr(evil), not R.safe_rel(evil))
check("safe_rel keeps edgar/b.json", R.safe_rel("edgar/b.json"))
be = FakeBucket()
be.objects["data/manifest.json"] = (json.dumps({"files": {"../escape.json": "00"}}).encode(), "application/json")
c, _ = quiet(R.pull, be, "bk", "data", DEST)
check("pull: unsafe name in manifest -> refused, no download", c["errors"] == {"unsafe-name": 1} and be.calls["get"] == 1 and not os.path.exists(DEST), (c, be.calls))
# no manifest, or an empty one
c, _ = quiet(R.pull, FakeBucket(), "bk", "data", DEST)
check("pull: no manifest -> fails", c["errors"] == {"no-manifest": 1}, c)
be.objects["data/manifest.json"] = (json.dumps({"files": {}}).encode(), "application/json")
c, _ = quiet(R.pull, be, "bk", "data", DEST)
check("pull: empty manifest -> fails", c["errors"] == {"empty-manifest": 1}, c)
# existing files in the folder are replaced, others kept
bp.objects["data/a.json"] = (b'{"a":1}', "application/json")
os.makedirs(DEST, exist_ok=True)
with open(DEST + "/a.json", "w") as f: f.write("old")
with open(DEST + "/keep.txt", "w") as f: f.write("k")
c, _ = quiet(R.pull, bp, "bk", "data", DEST)
check("pull over an existing folder: replaces listed files, keeps others", c["restored"] == 3 and open(DEST + "/a.json").read() == '{"a":1}' and os.path.exists(DEST + "/keep.txt"), c)
# main --pull: missing secrets -> exit 1 (the workflow falls back); success logs the count only
for k in R.ENV:
    os.environ.pop(k, None)
r, out = quiet(R.main, ["r2sync.py", "--pull", DEST, "data"])
check("main --pull, secrets missing: exit 1 with a warning", r == 1 and "::warning::" in out, out)
os.environ.update({"R2_ACCESS_KEY_ID": "id", "R2_SECRET_ACCESS_KEY": "sk", "R2_ENDPOINT": "https://secret-account.r2.cloudflarestorage.com", "R2_BUCKET": "sandy-data"})
saved_mc = R.make_client; R.make_client = lambda: bp
r, out = quiet(R.main, ["r2sync.py", "--pull", DEST, "data"])
check("main --pull: exit 0, count only", r == 0 and "3 files restored" in out and "a.json" not in out and "secret-account" not in out, out)
bp.objects["data/a.json"] = (b"bad", "application/json")
r, out = quiet(R.main, ["r2sync.py", "--pull", DEST, "data"])
check("main --pull failure: exit 1, warning, codes only", r == 1 and "checksum-mismatch x1" in out and "a.json" not in out, out)
R.make_client = saved_mc
for k in R.ENV:
    os.environ.pop(k, None)
shutil.rmtree(DEST, ignore_errors=True)

shutil.rmtree(ROOT, ignore_errors=True)
print(f"\n{'all passed' if not failures else str(failures) + ' failed'}")
sys.exit(failures)
