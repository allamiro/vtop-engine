"""The benchmark host's uploader: the queue's notes and this round's runs, to the launch's bucket.

    python3 sync.py light      the small files (up to 2 MB) and every row's evidence: after every finished row
    python3 sync.py all        everything: at the end of a stage, of the queue, and at the deadline
    python3 sync.py get KEY    print an object. Exit 3 when it is not there, 1 when that could not be found out

`BUCKET` is a bucket name, or an absolute directory that stands in for one (the tests use that). Only runs the queue
registered in `runs` are uploaded, never the results already committed in the checkout. A file that has not changed
since its last upload is skipped. Exit status 1 when any file could not be uploaded; the others still are.
"""
from __future__ import annotations

import fcntl
import gzip
import json
import os
import shutil
import sys
import tempfile

ROOT = os.environ.get("VTOP_KIT_ROOT", "/opt/vtop")
LIGHT_BYTES = 2_000_000
EVIDENCE = ("stored.jsonl.gz", "missing-repeated.json.gz")  # compare_common/row_evidence.py
GZIP_BYTES = 20_000_000


class Directory:
    """A directory as the bucket."""

    def __init__(self, path):
        self.path = path

    def put(self, path, key):
        target = os.path.join(self.path, key)
        os.makedirs(os.path.dirname(target), exist_ok=True)
        shutil.copyfile(path, target)

    def get(self, key):
        try:
            with open(os.path.join(self.path, key), "rb") as handle:
                return handle.read()
        except FileNotFoundError:
            return None


class S3:
    def __init__(self, bucket):
        import boto3

        self.client, self.bucket = boto3.client("s3", region_name=os.environ["REGION"]), bucket

    def put(self, path, key):
        self.client.upload_file(path, self.bucket, key)

    def get(self, key):
        from botocore.exceptions import ClientError

        try:
            return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()
        except ClientError as error:
            if error.response["Error"]["Code"] == "NoSuchKey":
                return None
            raise


def store():
    bucket = os.environ["BUCKET"]
    return Directory(bucket) if bucket.startswith("/") else S3(bucket)


def wanted(kind, relative):
    """Not a store snapshot, and of a soak's work directory only the logs."""
    parts = relative.split(os.sep)
    if any(part.startswith("snap-") for part in parts[:-1]):
        return False
    return kind != "soak" or not (parts[0] == "release" or (parts[0] == "work" and parts[1:2] != ["logs"]))


def files():
    """(key, path) of everything that belongs to this round."""
    roots = [("out", "out", os.path.join(ROOT, "out"))]
    try:
        with open(os.path.join(ROOT, "runs"), encoding="utf-8") as handle:
            for line in handle:
                kind, path = line.rstrip("\n").split("|", 1)
                roots.append((kind, f"{kind}/{os.path.basename(path)}", path))
    except FileNotFoundError:
        pass
    for kind, prefix, root in roots:
        for directory, _, names in os.walk(root):
            for name in sorted(names):
                path = os.path.join(directory, name)
                relative = os.path.relpath(path, root)
                if wanted(kind, relative):
                    yield f"{prefix}/{relative}", path


def upload(mode):
    lock = open(os.path.join(ROOT, "sync.lock"), "w")
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | (fcntl.LOCK_NB if mode == "light" else 0))
    except BlockingIOError:
        return 0  # another upload is running, and the next row brings the next one
    bucket, state, failures = store(), os.path.join(ROOT, "synced.json"), 0
    try:
        with open(state, encoding="utf-8") as handle:
            seen = json.load(handle)
    except (OSError, ValueError):
        seen = {}
    for key, path in files():
        try:
            facts = os.stat(path)
            mark = [facts.st_size, facts.st_mtime]
            large = facts.st_size > LIGHT_BYTES and os.path.basename(path) not in EVIDENCE
            if (mode == "light" and large) or seen.get(key) == mark:
                continue
            if facts.st_size > GZIP_BYTES and not path.endswith(".tgz"):
                with tempfile.NamedTemporaryFile(dir=os.environ.get("VTOP_KIT_TMP", "/data/tmp")) as packed:
                    with open(path, "rb") as source, gzip.open(packed.name, "wb", 3) as target:
                        shutil.copyfileobj(source, target)
                    bucket.put(packed.name, key + ".gz")
            else:
                bucket.put(path, key)
            seen[key] = mark
        except FileNotFoundError:
            continue  # it was removed while this ran
        except Exception as problem:  # one file must not keep the others from being saved
            print(f"not uploaded: {key}: {problem}", file=sys.stderr)
            failures += 1
    with open(state + ".new", "w", encoding="utf-8") as handle:
        json.dump(seen, handle)
    os.replace(state + ".new", state)
    return 1 if failures else 0


def main(argv):
    if argv[:1] == ["get"] and len(argv) == 2:
        found = store().get(argv[1])
        if found is None:
            return 3
        print(found.decode(errors="replace").strip())
        return 0
    if argv in (["light"], ["all"]):
        return upload(argv[0])
    print(__doc__, file=sys.stderr)
    return 2


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
