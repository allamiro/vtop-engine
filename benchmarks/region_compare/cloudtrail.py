"""S3's own record of each request's TLS version, cipher and key exchange (#747).

CloudTrail writes `tlsDetails` into every S3 data event. That is evidence from the other end of the connection, beside
the packets run.py captures at the engine's. The trail exists only while the cell runs:

    python3 benchmarks/region_compare/cloudtrail.py start  --trail vtop-region --log-bucket NAME --buckets A,B,C,D
    ... the round, and then 20 minutes: a log file arrives up to about a quarter of an hour late ...
    python3 benchmarks/region_compare/cloudtrail.py tally  --log-bucket NAME --buckets A,B,C,D
    python3 benchmarks/region_compare/cloudtrail.py stop   --trail vtop-region --log-bucket NAME

These calls need the operator's sign-in, not the benchmark host's role. Where that sign-in lives in a script runner,
add `--print-script`: it prints this file with the one call at its end, and makes none itself.

`tally` ends non-zero when an engine request used a classical key exchange or a TLS older than 1.3, when it found no
engine request at all (NO RESULT), and when a bucket's engine requests carry no key exchange.
"""
from __future__ import annotations

import collections
import gzip
import json

# The engine's requests carry the AWS SDK for Rust's name; the harness's reads carry Boto3's.
ENGINE_AGENT = "aws-sdk-rust"
HYBRID = ("X25519MLKEM768", "SecP256r1MLKEM768", "SecP384r1MLKEM1024")
HOME_REGION = "us-east-1"


def clients():
    import boto3

    return {name: boto3.client(name, region_name=HOME_REGION) for name in ("cloudtrail", "s3", "sts")}


def start(aws, trail, log_bucket, buckets):
    """One trail over all regions with data events of these buckets only, into a new private bucket."""
    account = aws["sts"].get_caller_identity()["Account"]
    arn = f"arn:aws:cloudtrail:{HOME_REGION}:{account}:trail/{trail}"
    aws["s3"].create_bucket(Bucket=log_bucket)
    aws["s3"].put_public_access_block(Bucket=log_bucket, PublicAccessBlockConfiguration=dict.fromkeys(
        ("BlockPublicAcls", "IgnorePublicAcls", "BlockPublicPolicy", "RestrictPublicBuckets"), True))
    aws["s3"].put_bucket_lifecycle_configuration(Bucket=log_bucket, LifecycleConfiguration={"Rules": [{
        "ID": "expire", "Status": "Enabled", "Filter": {"Prefix": ""}, "Expiration": {"Days": 30}}]})
    service = {"Effect": "Allow", "Principal": {"Service": "cloudtrail.amazonaws.com"}}
    only = {"aws:SourceArn": arn}
    aws["s3"].put_bucket_policy(Bucket=log_bucket, Policy=json.dumps({"Version": "2012-10-17", "Statement": [
        {**service, "Action": "s3:GetBucketAcl", "Resource": f"arn:aws:s3:::{log_bucket}",
         "Condition": {"StringEquals": only}},
        {**service, "Action": "s3:PutObject", "Resource": f"arn:aws:s3:::{log_bucket}/AWSLogs/*",
         "Condition": {"StringEquals": {**only, "s3:x-amz-acl": "bucket-owner-full-control"}}}]}))
    aws["cloudtrail"].create_trail(Name=trail, S3BucketName=log_bucket, IsMultiRegionTrail=True,
                                   IncludeGlobalServiceEvents=True)
    aws["cloudtrail"].put_event_selectors(TrailName=trail, AdvancedEventSelectors=[{
        "Name": "the cell's buckets", "FieldSelectors": [
            {"Field": "eventCategory", "Equals": ["Data"]},
            {"Field": "resources.type", "Equals": ["AWS::S3::Object"]},
            {"Field": "resources.ARN", "StartsWith": [f"arn:aws:s3:::{bucket}/" for bucket in buckets]}]}])
    aws["cloudtrail"].start_logging(Name=trail)
    return {"logging": aws["cloudtrail"].get_trail_status(Name=trail)["IsLogging"], "buckets": len(buckets)}


def stop(aws, trail, log_bucket):
    """Delete the trail, then its bucket. Each is tried whatever became of the other, and what is left is named."""
    left = {}
    try:
        aws["cloudtrail"].delete_trail(Name=trail)
    except Exception as problem:
        left["trail"] = str(problem)[:300]
    try:
        for page in aws["s3"].get_paginator("list_objects_v2").paginate(Bucket=log_bucket):
            keys = [{"Key": entry["Key"]} for entry in page.get("Contents", ())]
            if keys:
                aws["s3"].delete_objects(Bucket=log_bucket, Delete={"Objects": keys, "Quiet": True})
        aws["s3"].delete_bucket(Bucket=log_bucket)
    except Exception as problem:
        left["log bucket"] = str(problem)[:300]
    return {"left": left}


def records(aws, log_bucket):
    """Every event in the trail's log files."""
    for page in aws["s3"].get_paginator("list_objects_v2").paginate(Bucket=log_bucket):
        for entry in page.get("Contents", ()):
            if entry["Key"].endswith(".json.gz") and "/CloudTrail-Digest/" not in entry["Key"]:
                body = aws["s3"].get_object(Bucket=log_bucket, Key=entry["Key"])["Body"].read()
                yield from json.loads(gzip.decompress(body)).get("Records", ())


def tally(events, buckets):
    """The engine's requests per bucket: how many, and by operation, version, cipher and key exchange.

    `verdict` is `ok`, `CLASSICAL`, or `NO RESULT`. An event without `tlsDetails` counts as `not recorded`, and an
    event id that was delivered twice counts once."""
    seen, found = set(), {bucket: collections.Counter() for bucket in buckets}
    for event in events:
        bucket = (event.get("requestParameters") or {}).get("bucketName")
        if bucket not in found or ENGINE_AGENT not in (event.get("userAgent") or "") or event["eventID"] in seen:
            continue
        seen.add(event["eventID"])
        tls = event.get("tlsDetails") or {}
        found[bucket][(event["eventName"], tls.get("tlsVersion", "not recorded"),
                       tls.get("cipherSuite", "not recorded"), tls.get("keyExchange", "not recorded"))] += 1
    out, verdicts = {}, []
    for number, counts in enumerate(found.values(), 1):
        rows = [dict(zip(("operation", "version", "cipher", "key_exchange", "requests"), (*key, count)))
                for key, count in sorted(counts.items())]
        unknown = sum(row["requests"] for row in rows if "not recorded" in (row["version"], row["key_exchange"]))
        old = sum(row["requests"] for row in rows
                  if row["version"] not in ("TLSv1.3", "not recorded")
                  or row["key_exchange"] not in (*HYBRID, "not recorded"))
        verdict = "CLASSICAL" if old else "NO RESULT" if unknown or not rows else "ok"
        verdicts.append(verdict)
        out[f"bucket {number}"] = {"requests": sum(counts.values()), "classical": old, "not_recorded": unknown,
                                   "verdict": verdict, "rows": rows}
    worst = next((v for v in ("CLASSICAL", "NO RESULT") if v in verdicts), "ok" if verdicts else "NO RESULT")
    return {"verdict": worst, "buckets": out}


# --- command line ---


def printed(call):
    """This file up to its command line, and one call: what a script runner without this repository can run."""
    with open(__file__, encoding="utf-8") as handle:
        body = handle.read().split("# --- command line ---")[0].rstrip()
    return f"{body}\n\n\nresult = {call}\nresult"


def main(argv=None):
    import argparse
    import sys

    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("start", "tally", "stop"))
    parser.add_argument("--trail", default="vtop-region")
    parser.add_argument("--log-bucket", required=True)
    parser.add_argument("--buckets", default="", help="the cell's buckets, separated by commas, home region first")
    parser.add_argument("--print-script", action="store_true")
    args = parser.parse_args(argv)
    buckets = [name for name in args.buckets.split(",") if name]
    if args.action != "stop" and not buckets:
        print("refused: --buckets names none, and a trail without a scope records every bucket", file=sys.stderr)
        return 2
    calls = {"start": f"start(clients(), {args.trail!r}, {args.log_bucket!r}, {buckets!r})",
             "stop": f"stop(clients(), {args.trail!r}, {args.log_bucket!r})",
             "tally": f"tally(records(clients(), {args.log_bucket!r}), {buckets!r})"}
    if args.print_script:
        print(printed(calls[args.action]))
        return 0
    aws = clients()
    if args.action == "start":
        answer = start(aws, args.trail, args.log_bucket, buckets)
    elif args.action == "stop":
        answer = stop(aws, args.trail, args.log_bucket)
    else:
        answer = tally(records(aws, args.log_bucket), buckets)
    print(json.dumps(answer, indent=1))
    return 0 if answer.get("verdict", "ok") == "ok" and not answer.get("left") and answer.get("logging", True) else 1


if __name__ == "__main__":
    raise SystemExit(main())
