"""Copy a folder of data files to a Cloudflare R2 bucket, sending only what changed; or restore it from there.

    python .github/scripts/r2sync.py <folder> <prefix>          e.g.  r2sync.py out data   |   r2sync.py pos data-pos
    python .github/scripts/r2sync.py --pull <folder> <prefix>   restore: every file the manifest lists, into <folder>
    python .github/scripts/r2sync.py --get <key> <file>         one object written by someone else (no manifest), e.g.
                                                                 requests/cover.json from the site; absent: <file> removed

Each file in <folder> becomes the object <prefix>/<relative path>. The bucket keeps <prefix>/manifest.json: the SHA-256 of
every file it holds. A run hashes the local files and compares them with that manifest:
  - new or changed files are uploaded with their SHA-256 checksum (R2 checks it and refuses a corrupted upload),
  - files that are gone locally are deleted from the bucket,
  - the manifest is written last, and only when every upload and delete succeeded; otherwise the next run
    compares against the old manifest and tries again.
With no manifest yet (first run), the objects under <prefix>/ are listed and every local file is uploaded.

Safety: an empty or missing folder never empties the bucket, and a run that would delete more than half of the files
(and over 20 of them) stops instead.

--pull (the jobs' memory between runs): downloads every file the
manifest lists and checks its SHA-256 against the manifest. Files go to a temporary folder first and are moved into
<folder> only when all of them arrived intact, so a failed restore leaves <folder> as it was (exit 1: the workflow
then falls back). Names that could leave <folder> (absolute, "..", backslashes) are refused, and so is a missing
or empty manifest. Logs show the count only.

Settings come from the environment (GitHub Actions secrets): R2_ACCESS_KEY_ID, R2_SECRET_ACCESS_KEY,
R2_ENDPOINT (https://<account-id>.r2.cloudflarestorage.com), R2_BUCKET. When one is missing the run is skipped with a warning.
Logs show only counts, the prefix and the bucket name: never keys, the endpoint, file names or contents.
Exit code: 0 done or skipped, 1 something failed (the workflows turn that into a warning). --pull with secrets missing: 1;
--pull of a prefix never published (no manifest): 3.
Test: tests/r2sync_test.py (a fake bucket, no network, no boto3 needed).
"""
import base64, concurrent.futures, datetime, hashlib, json, mimetypes, os, shutil, sys

MANIFEST = "manifest.json"
ENV = ("R2_ACCESS_KEY_ID", "R2_SECRET_ACCESS_KEY", "R2_ENDPOINT", "R2_BUCKET")
WORKERS = 8
MASS_DELETE_SHARE, MASS_DELETE_MIN = 0.5, 20


def log(msg):
    print(msg, flush=True)


def scan(root):
    """{relative path with / : (sha256 hex, absolute path)} for every regular file under root, .git and links skipped."""
    out = {}
    for d, dirs, files in os.walk(root):
        dirs[:] = sorted(x for x in dirs if x != ".git" and not os.path.islink(os.path.join(d, x)))
        for f in sorted(files):
            p = os.path.join(d, f)
            if os.path.islink(p) or not os.path.isfile(p):
                continue
            rel = os.path.relpath(p, root).replace(os.sep, "/")
            if rel == MANIFEST:
                log(f"::warning::r2sync: a local file named {MANIFEST} is skipped (the name is reserved for the manifest)")
                continue
            h = hashlib.sha256()
            with open(p, "rb") as fh:
                for chunk in iter(lambda: fh.read(1 << 20), b""):
                    h.update(chunk)
            out[rel] = (h.hexdigest(), p)
    return out


def plan(local, remote):
    """local {path: (sha, abs)}, remote {path: sha or None (unknown)} -> (paths to upload, paths to delete, unchanged count)."""
    up = sorted(p for p, (sha, _) in local.items() if remote.get(p) != sha)
    gone = sorted(p for p in remote if p not in local)
    return up, gone, len(local) - len(up)


def err_code(e):
    """A short, safe description of an error: the S3 error code or the exception class, never its message (which may hold the endpoint)."""
    code = (getattr(e, "response", None) or {}).get("Error", {}).get("Code")
    return str(code) if code else type(e).__name__


def content_type(path):
    t, enc = mimetypes.guess_type(path)
    if enc == "gzip":
        return "application/gzip"
    if t == "application/json" or path.endswith(".json"):
        return "application/json; charset=utf-8"
    return t or "application/octet-stream"


def put(client, bucket, key, body, sha_hex, ctype):
    client.put_object(Bucket=bucket, Key=key, Body=body, ContentType=ctype,
                      ChecksumSHA256=base64.b64encode(bytes.fromhex(sha_hex)).decode("ascii"))


def read_manifest(client, bucket, prefix):
    """{path: sha} from the bucket's manifest, or None when there is none."""
    try:
        body = client.get_object(Bucket=bucket, Key=f"{prefix}/{MANIFEST}")["Body"].read()
    except Exception as e:
        if err_code(e) in ("NoSuchKey", "404", "NotFound"):
            return None
        raise
    files = json.loads(body).get("files")
    if not isinstance(files, dict):
        raise ValueError("manifest has no files map")
    return files


def list_prefix(client, bucket, prefix):
    """{path: None} for every object under prefix/ except the manifest (their hashes are unknown)."""
    out, token = {}, None
    while True:
        kw = {"Bucket": bucket, "Prefix": prefix + "/"}
        if token:
            kw["ContinuationToken"] = token
        r = client.list_objects_v2(**kw)
        for o in r.get("Contents", []):
            rel = o["Key"][len(prefix) + 1:]
            if rel and rel != MANIFEST:
                out[rel] = None
        if not r.get("IsTruncated"):
            return out
        token = r.get("NextContinuationToken")


def sync(client, bucket, prefix, root, workers=WORKERS):
    """Bring bucket/prefix/ in line with root. Returns a dict of counts; 'failed' > 0 means the manifest was not written."""
    c = {"uploaded": 0, "deleted": 0, "unchanged": 0, "failed": 0, "errors": {}}

    def fail(e):
        c["failed"] += 1
        k = err_code(e)
        c["errors"][k] = c["errors"].get(k, 0) + 1

    local = scan(root) if os.path.isdir(root) else {}
    if not local:
        log(f"::warning::r2sync {prefix}: no local files, nothing sent (the bucket is left as it is)")
        c["skipped"] = True
        return c
    remote = read_manifest(client, bucket, prefix)
    first = remote is None
    if first:
        remote = list_prefix(client, bucket, prefix)
    up, gone, c["unchanged"] = plan(local, remote)
    if len(gone) > MASS_DELETE_MIN and len(gone) > MASS_DELETE_SHARE * len(remote):
        log(f"::warning::r2sync {prefix}: would delete {len(gone)} of {len(remote)} files; stopped, nothing changed")
        c["failed"] += 1
        c["errors"]["mass-delete-guard"] = 1
        return c

    def upload(rel):
        sha, path = local[rel]
        with open(path, "rb") as fh:
            body = fh.read()
        if hashlib.sha256(body).hexdigest() != sha:   # changed since the scan: let the next run send it
            raise RuntimeError("file changed during sync")
        put(client, bucket, f"{prefix}/{rel}", body, sha, content_type(rel))

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
        for f in concurrent.futures.as_completed([ex.submit(upload, rel) for rel in up]):
            try:
                f.result()
                c["uploaded"] += 1
            except Exception as e:
                fail(e)

    for i in range(0, len(gone), 1000):   # DeleteObjects takes at most 1,000 keys
        batch = gone[i:i + 1000]
        try:
            r = client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": f"{prefix}/{p}"} for p in batch], "Quiet": True})
            errs = r.get("Errors") or []
            for e in errs:
                c["failed"] += 1
                k = str(e.get("Code") or "DeleteError")
                c["errors"][k] = c["errors"].get(k, 0) + 1
            c["deleted"] += len(batch) - len(errs)
        except Exception as e:
            for _ in batch:
                fail(e)

    if c["failed"] == 0:
        doc = {"version": 1, "updated": datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
               "files": {p: sha for p, (sha, _) in sorted(local.items())}}
        body = json.dumps(doc, separators=(",", ":")).encode("utf-8")
        try:
            put(client, bucket, f"{prefix}/{MANIFEST}", body, hashlib.sha256(body).hexdigest(), "application/json; charset=utf-8")
        except Exception as e:
            fail(e)
    c["first"] = first
    return c


def safe_rel(rel):
    """True for a plain relative path with / that stays inside the folder."""
    if not isinstance(rel, str) or not rel or rel.startswith("/") or "\\" in rel or ":" in rel or "\0" in rel:
        return False
    return all(part not in ("", ".", "..") for part in rel.split("/")) and rel != MANIFEST


def pull(client, bucket, prefix, root, workers=WORKERS):
    """Restore root from bucket/prefix/ (every file the manifest lists, SHA-256 checked). All or nothing.
    Returns a dict of counts; 'failed' > 0 means root was not touched."""
    c = {"restored": 0, "failed": 0, "errors": {}}

    def fail(code, n=1):
        c["failed"] += n
        c["errors"][code] = c["errors"].get(code, 0) + n

    files = read_manifest(client, bucket, prefix)
    if not files:
        fail("no-manifest" if files is None else "empty-manifest")
        return c
    bad = [p for p in files if not safe_rel(p) or not isinstance(files[p], str)]
    if bad:
        fail("unsafe-name", len(bad))
        return c
    tmp = root.rstrip("/\\") + ".r2pull"
    shutil.rmtree(tmp, ignore_errors=True)

    def fetch(rel):
        body = client.get_object(Bucket=bucket, Key=f"{prefix}/{rel}")["Body"].read()
        if hashlib.sha256(body).hexdigest() != files[rel]:
            raise RuntimeError("checksum")
        dest = os.path.join(tmp, *rel.split("/"))
        os.makedirs(os.path.dirname(dest), exist_ok=True)
        with open(dest, "wb") as fh:
            fh.write(body)

    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as ex:
            for f in concurrent.futures.as_completed([ex.submit(fetch, rel) for rel in sorted(files)]):
                try:
                    f.result()
                    c["restored"] += 1
                except RuntimeError:
                    fail("checksum-mismatch")
                except Exception as e:
                    fail(err_code(e))
        if c["failed"]:
            c["restored"] = 0
            return c
        for rel in sorted(files):
            dest = os.path.join(root, *rel.split("/"))
            os.makedirs(os.path.dirname(dest), exist_ok=True)
            os.replace(os.path.join(tmp, *rel.split("/")), dest)
        return c
    finally:
        shutil.rmtree(tmp, ignore_errors=True)


def get_one(client, bucket, key, dest):
    """One object, no manifest (written by the site, not by r2sync). → "got", "absent"; raises on other errors."""
    try:
        body = client.get_object(Bucket=bucket, Key=key)["Body"].read()
    except Exception as e:
        if err_code(e) in ("NoSuchKey", "404"):
            if os.path.exists(dest): os.remove(dest)
            return "absent"
        raise
    tmp = dest + ".tmp"
    with open(tmp, "wb") as fh:
        fh.write(body)
    os.replace(tmp, dest)
    return "got"


def make_client():
    import boto3
    from botocore.config import Config
    return boto3.client(
        "s3", endpoint_url=os.environ["R2_ENDPOINT"], region_name="auto",
        aws_access_key_id=os.environ["R2_ACCESS_KEY_ID"], aws_secret_access_key=os.environ["R2_SECRET_ACCESS_KEY"],
        # Cloudflare's advice for boto3 >= 1.36: send the default CRC checksums only where S3 requires them. Uploads still carry
        # the SHA-256 given above, which R2 verifies.
        config=Config(request_checksum_calculation="when_required", response_checksum_validation="when_required",
                      retries={"max_attempts": 5, "mode": "standard"}, connect_timeout=10, read_timeout=60,
                      max_pool_connections=WORKERS * 2))


def main(argv):
    if len(argv) == 4 and argv[1] == "--get":
        key, dest = argv[2], argv[3]
        if not safe_rel(key) or key.startswith(("data/", "data-pos/")):
            log("r2sync --get: a plain key outside the published prefixes, e.g. requests/cover.json")
            return 1
        missing = [k for k in ENV if not os.environ.get(k)]
        if missing:
            log(f"::warning::r2sync --get: skipped, secrets not set: {', '.join(missing)}")
            return 1
        try:
            r = get_one(make_client(), os.environ["R2_BUCKET"], key, dest)
        except Exception as e:
            log(f"::warning::r2sync --get: failed ({err_code(e)})")
            return 1
        log(f"R2 get: 1 object {r}")   # never the key or contents
        return 0
    pulling = len(argv) > 1 and argv[1] == "--pull"
    if pulling:
        argv = argv[:1] + argv[2:]
    if len(argv) != 3:
        log("usage: r2sync.py [--pull] <folder> <prefix>")
        return 1
    root, prefix = argv[1], argv[2].strip("/")
    if not prefix or "/" in prefix or prefix.startswith("."):
        log("r2sync: the prefix must be one plain folder name, e.g. data")
        return 1
    missing = [k for k in ENV if not os.environ.get(k)]
    if missing:
        log(f"::warning::r2sync {prefix}: skipped, secrets not set: {', '.join(missing)}")
        return 1 if pulling else 0
    bucket = os.environ["R2_BUCKET"]
    if pulling:
        try:
            c = pull(make_client(), bucket, prefix, root)
        except Exception as e:
            log(f"::warning::r2sync {prefix}: restore failed ({err_code(e)}), folder left as it was")
            return 1
        if c["errors"] == {"no-manifest": 1}:
            log(f"R2 {prefix}: nothing published yet (no manifest), folder left as it was")
            return 3            # distinct from a failed restore: the caller may start this prefix empty
        if c["failed"]:
            errs = ", ".join(f"{k} x{n}" for k, n in sorted(c["errors"].items()))
            log(f"::warning::r2sync {prefix}: restore failed ({errs}), folder left as it was")
            return 1
        log(f"R2 {prefix} <- bucket {bucket}: {c['restored']} files restored")
        return 0
    try:
        c = sync(make_client(), bucket, prefix, root)
    except Exception as e:
        log(f"::warning::r2sync {prefix}: failed ({err_code(e)}), nothing changed after this point")
        return 1
    if c.get("skipped"):
        return 0
    errs = ", ".join(f"{k} x{n}" for k, n in sorted(c["errors"].items()))
    log(f"R2 {prefix} -> bucket {bucket}: {c['uploaded']} uploaded, {c['deleted']} deleted, {c['unchanged']} unchanged"
        + (" (first sync)" if c.get("first") else "") + (f", {c['failed']} failed: {errs}" if c["failed"] else ""))
    if c["failed"]:
        log(f"::warning::r2sync {prefix}: {c['failed']} operations failed, manifest kept as it was")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
