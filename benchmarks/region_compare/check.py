"""The harness's own reading of the bucket (#747): every object, compared with what was sent.

Nothing here is the engine's word. The harness lists the prefix with its own client, over TLS with certificate checks
on, reads every object to its last byte, and compares SHA-256 with the source files and with the manifests. `boto3`
is imported only when a store is opened, so the rules below are tested without it.
"""
from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Iterable, Sequence
from concurrent.futures import ThreadPoolExecutor
from typing import NamedTuple

WORKERS = 48
MANIFEST = ".manifest.json"


class Object(NamedTuple):
    key: str
    size: int
    sha256: str
    body: bytes  # a manifest's text; empty for data


class Verdict(NamedTuple):
    files_expected: int
    objects_committed: int
    objects_mismatched: int
    objects_extra: int
    manifests: int
    manifests_bad: int
    payload_bytes: int
    problems: list[str]

    def columns(self) -> dict[str, int]:
        return {name: value for name, value in self._asdict().items() if name != "problems"}


def judge(sent: dict[str, tuple[int, str]], bucket: str, objects: Sequence[Object]) -> Verdict:
    """`sent` is {file name: (size, sha256)} as the files were written; `objects` is all that the prefix holds.

    A file has arrived when an object with its size and SHA-256 is there. A second object with the same bytes is an
    extra (the duplicate a kill could leave), and one with other bytes than any file's is a mismatch. Each file needs
    a manifest that names its path and an object that is there with the size and SHA-256 the manifest states. A
    second manifest for a file is counted, not judged: a batch that was cut off after its manifest was written is
    archived again under a new batch id, and both manifests name the same object."""
    names = {facts: name for name, facts in sent.items()}
    data = {o.key: o for o in objects if not o.key.endswith((MANIFEST, ".receipt.json"))}
    manifests = [o for o in objects if o.key.endswith(MANIFEST)]
    copies: dict[tuple[int, str], int] = {}
    problems = []
    mismatched = 0
    for key, found in sorted(data.items()):
        facts = (found.size, found.sha256)
        if facts in names:
            copies[facts] = copies.get(facts, 0) + 1
        else:
            mismatched += 1
            problems.append(f"{key} holds {found.size} bytes that are no file's")
    problems += [f"{name} is in no object" for facts, name in names.items() if facts not in copies]
    vouched: set[str] = set()
    bad = 0
    for manifest in manifests:
        try:
            said = json.loads(manifest.body)
            uri, size, digest = (said["object"][field] for field in ("uri", "size_bytes", "checksum"))
            algorithm, path = said["object"]["checksum_algorithm"], said["source_progress"]["path"]
        except (ValueError, KeyError, TypeError) as exc:
            bad += 1
            problems.append(f"{manifest.key} cannot be read: {exc!r}")
            continue
        stored, name = data.get(uri[len(f"s3://{bucket}/"):]), os.path.basename(path)
        if not uri.startswith(f"s3://{bucket}/") or stored is None:
            why = "names an object that is not there"
        elif algorithm != "sha256" or (stored.size, stored.sha256) != (size, digest):
            why = "does not match its object"
        elif sent.get(name) != (size, digest):
            why = f"names {name}, which holds something else"
        else:
            vouched.add(name)
            continue
        bad += 1
        problems.append(f"{manifest.key} {why}")
    for name in sorted(set(sent) - vouched):
        bad += 1
        problems.append(f"no good manifest names {name}")
    return Verdict(len(sent), len(copies), mismatched, sum(n - 1 for n in copies.values()), len(manifests), bad,
                   sum(size for size, _digest in copies), problems)


class Store:
    """One region's bucket, through the harness's own client. Certificate checks cannot be turned off here."""

    def __init__(self, region: str, bucket: str, endpoint: str | None, ca_file: str | None,
                 credentials: dict[str, str] | None):
        import boto3
        from botocore.config import Config

        self.region, self.bucket = region, bucket
        self.client = boto3.client(
            "s3", region_name=region, endpoint_url=endpoint or f"https://s3.{region}.amazonaws.com",
            verify=ca_file or True, **(credentials or {}),
            config=Config(signature_version="s3v4", max_pool_connections=WORKERS,
                          s3={"addressing_style": "path" if endpoint else "virtual"},
                          retries={"max_attempts": 8, "mode": "standard"}))

    def create(self) -> None:
        place = {} if self.region == "us-east-1" else {
            "CreateBucketConfiguration": {"LocationConstraint": self.region}}
        self.client.create_bucket(Bucket=self.bucket, **place)

    def protect(self) -> None:
        """Private, and what a round leaves behind goes away by itself after three days."""
        self.client.put_public_access_block(Bucket=self.bucket, PublicAccessBlockConfiguration=dict.fromkeys(
            ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"), True))
        self.client.put_bucket_lifecycle_configuration(Bucket=self.bucket, LifecycleConfiguration={"Rules": [{
            "ID": "expire", "Status": "Enabled", "Filter": {"Prefix": ""}, "Expiration": {"Days": 3},
            "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}]})

    def remove(self) -> None:
        self.empty("")
        self.client.delete_bucket(Bucket=self.bucket)

    def keys(self, prefix: str) -> list[str]:
        pages = self.client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix)
        return [entry["Key"] for page in pages for entry in page.get("Contents", ())]

    def read(self, key: str) -> Object:
        body = self.client.get_object(Bucket=self.bucket, Key=key)["Body"]
        digest, size, kept = hashlib.sha256(), 0, b""
        for chunk in body.iter_chunks(1 << 20):
            digest.update(chunk)
            size += len(chunk)
            if key.endswith(MANIFEST):
                kept += chunk
        return Object(key, size, digest.hexdigest(), kept)

    def read_all(self, prefix: str) -> list[Object]:
        with ThreadPoolExecutor(WORKERS) as pool:
            return list(pool.map(self.read, self.keys(prefix)))

    def put(self, key: str, body: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=body)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def in_progress(self, sessions: Iterable[tuple[str, str]]) -> int:
        """How many of these (key, upload id) the store holds as unfinished uploads. Asked key by key: MinIO lists
        the uploads of one key only."""
        count = 0
        for key, upload in sessions:
            answer = self.client.list_multipart_uploads(Bucket=self.bucket, Prefix=key)
            count += any(entry["Key"] == key and entry["UploadId"] == upload for entry in answer.get("Uploads", ()))
        return count

    def empty(self, prefix: str) -> None:
        keys = self.keys(prefix)
        for start in range(0, len(keys), 1000):
            answer = self.client.delete_objects(Bucket=self.bucket, Delete={
                "Objects": [{"Key": key} for key in keys[start:start + 1000]], "Quiet": True})
            if answer.get("Errors"):
                raise RuntimeError(f"{len(answer['Errors'])} objects could not be deleted")
