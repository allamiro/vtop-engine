"""A stand-in for AWS that keeps the rules the launch kit leans on (test_aws_kit.py). No network, no boto3.

It answers an error with the HTTP status AWS documents (`STATUS`), lists only the instances of the region that is asked,
and honours `IfNoneMatch` and `ExpectedBucketOwner` on objects.

It refuses what AWS refuses: an argument to `boto3.client` that the script runner does not take, a schedule in the
past, with no role or with a name that is taken, user-data over 16 KB, a bucket name that is not one, a bucket deleted
while it holds objects, an instance type or a role that the account's policies refuse (`refused_types`,
`refused_roles`), in a dry run as in a real one, and a client token that comes back with other parameters. With
`same_token = "returns"` it gives the host that token started, in whatever state that is now: AWS may do either. A host
that ends loses its tags, and AWS writes no time for one that shut itself down. A host is unlisted with `forget()`.
"""
from __future__ import annotations

import datetime as dt
import io
import itertools
import json
import re
import sys
import types
import uuid

UTC = dt.timezone.utc


class ClientError(Exception):
    def __init__(self, response, operation):
        self.response = response
        super().__init__(f"{response['Error']['Code']} on {operation}: {response['Error']['Message']}")


# "Error codes for the Amazon EC2 API": want of capacity is a server error, as EC2's own faults are. S3's from its list
# of error responses and from "How to prevent object overwrites with conditional writes".
STATUS = {"InsufficientInstanceCapacity": 500, "InsufficientVolumeCapacity": 500, "InternalError": 500,
          "Unavailable": 503, "RequestLimitExceeded": 503, "UnauthorizedOperation": 403, "AccessDenied": 403,
          "NoSuchBucket": 404, "NoSuchKey": 404, "BucketAlreadyExists": 409, "BucketAlreadyOwnedByYou": 409,
          "BucketNotEmpty": 409, "ConditionalRequestConflict": 409, "PreconditionFailed": 412,
          "ConflictException": 409, "ResourceNotFoundException": 404, "InternalServerException": 500}


def error(code, operation, message="refused by the stub"):
    status = STATUS.get(code, 400)
    return ClientError({"Error": {"Code": code, "Message": message},
                        "ResponseMetadata": {"HTTPStatusCode": status}}, operation)


class Pages:
    def __init__(self, pages):
        self.pages = pages

    def paginate(self, **kwargs):
        return self.pages(**kwargs)


class Aws:
    """The account. `fail` maps an operation to an error code, or to a callable that is run in its place."""

    account = "0" * 12
    digest = uuid.uuid5(uuid.NAMESPACE_DNS, account).hex[:12]
    ledger = f"vtop-bench-{digest}-ledger"
    same_token = "mismatch"

    def __init__(self, billed="0.00", ledger=True):
        self.billed, self.hosts, self.schedules, self.buckets, self.groups = billed, [], {}, {}, []
        self.calls, self.fail, self.regions, self.numbers = [], {}, {}, itertools.count()
        self.bucket_tags = {}
        self.foreign = set()  # buckets of these names belong to another account
        self.refused_types, self.refused_roles = set(), set()  # what the account's policies do not let the operator do
        if ledger:
            self.buckets[self.ledger] = {
                "ledger.json": b'{"made":"2026-12-01T00:00Z","total":0,"unbilled":0}'}

    def client(self, name, region_name=None):
        return Client(self, name, region_name)

    def results(self):
        """The buckets of launches."""
        return {name: held for name, held in self.buckets.items() if name != self.ledger}

    def records(self):
        return [json.loads(body) for key, body in self.buckets[self.ledger].items() if key.startswith("hosts/")]

    def keep(self, record):
        """Put a record into the ledger, or change one, behind the kit's back."""
        self.buckets[self.ledger][f"hosts/{record['token']}.json"] = json.dumps(record).encode()

    def forget(self, host):
        """An hour after its end EC2 lists a host no more."""
        self.hosts.remove(host)

    def live(self):
        return [host for host in self.hosts if host["State"]["Name"] in ("pending", "running")]

    def end(self, host, reason, minutes=None):
        at = host["LaunchTime"] + dt.timedelta(minutes=minutes) if minutes else dt.datetime.now(UTC)
        host["State"]["Name"] = "terminated"
        host["StateReason"] = {"Code": reason}
        host["Tags"] = []
        host["StateTransitionReason"] = "" if reason == "Client.InstanceInitiatedShutdown" else (
            f"User initiated ({at:%Y-%m-%d %H:%M:%S} GMT)")

    def add_host(self, tags, launched, state="running", region="us-east-1"):
        self.hosts.append({"InstanceId": f"i-stub{next(self.numbers)}", "State": {"Name": state},
                           "LaunchTime": launched, "ClientToken": "", "region": region,
                           "Tags": [{"Key": key, "Value": value} for key, value in tags.items()]})
        return self.hosts[-1]

    def refuse(self, code):
        raise error(code, "stub")

    # ---- sts, ce

    def get_caller_identity(self):
        return {"Account": self.account}

    def get_cost_and_usage(self, TimePeriod, Granularity, Metrics):
        assert TimePeriod["Start"].endswith("-01") and Granularity == "MONTHLY" and Metrics == ["UnblendedCost"]
        if self.billed is None:
            return {"ResultsByTime": []}
        return {"ResultsByTime": [{"Total": {"UnblendedCost": {"Amount": self.billed, "Unit": "USD"}}}]}

    # ---- ec2

    def describe_instances(self, Filters):
        def matches(host):
            tags = {tag["Key"]: tag["Value"] for tag in host["Tags"]}
            return all(tags.get(one["Name"].removeprefix("tag:")) in one["Values"] for one in Filters)

        yield {"Reservations": [{"Instances": [host]} for host in self.hosts
                                if host["region"] == self.calling_from and matches(host)]}
        yield {"Reservations": []}

    def describe_images(self, Owners, Filters):
        names = ["ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-20261201",
                 "ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-20261215"]
        return {"Images": [] if Owners != ["amazon"] else [
            {"ImageId": f"image-{name[-8:]}", "Name": name, "CreationDate": name[-8:], "RootDeviceName": "/dev/sda1"}
            for name in names]}

    def run_instances(self, DryRun=False, **request):
        assert request["ImageId"] == "image-20261215", "the newest image"
        if len(request["UserData"].encode()) > 16384:
            raise error("InvalidUserData.Malformed", "RunInstances")
        profile = request.get("IamInstanceProfile", {}).get("Name")
        if request["InstanceType"] in self.refused_types:
            raise error("UnauthorizedOperation", "RunInstances", "explicit deny in an identity-based policy")
        if profile in self.refused_roles:
            raise error("UnauthorizedOperation", "RunInstances", "not authorized to perform iam:PassRole")
        if DryRun:
            raise error("DryRunOperation", "RunInstances", "Request would have succeeded, but DryRun flag is set.")
        for host in self.hosts:
            if (host["ClientToken"], host["region"]) == (request["ClientToken"], self.calling_from):
                if self.same_token == "terminated" and host["State"]["Name"] == "terminated":
                    raise error("IdempotentInstanceTerminated", "RunInstances")
                if self.same_token == "mismatch" and host["request"] != request:
                    raise error("IdempotentParameterMismatch", "RunInstances")
                return {"Instances": [host]}
        tags = next(one["Tags"] for one in request["TagSpecifications"] if one["ResourceType"] == "instance")
        host = self.add_host({tag["Key"]: tag["Value"] for tag in tags}, dt.datetime.now(UTC), "pending",
                             self.calling_from)
        host.update(ClientToken=request["ClientToken"], request=request)
        return {"Instances": [host]}

    def terminate_instances(self, InstanceIds):
        out = []
        for host in self.hosts:
            if host["InstanceId"] in InstanceIds:
                self.end(host, "Client.UserInitiatedShutdown")
                out.append({"InstanceId": host["InstanceId"], "CurrentState": {"Name": "shutting-down"}})
        return {"TerminatingInstances": out}

    def describe_security_groups(self, Filters):
        return {"SecurityGroups": self.groups}

    def create_security_group(self, GroupName, Description):
        self.groups.append({"GroupId": "sg-stub", "IpPermissions": []})
        return {"GroupId": "sg-stub"}

    def get_console_output(self, InstanceId):
        return {"Output": "console text"}

    def describe_volumes(self):
        return {"Volumes": []}

    def describe_addresses(self):
        return {"Addresses": []}

    def describe_snapshots(self, OwnerIds):
        return {"Snapshots": []}

    # ---- scheduler

    def create_schedule(self, Name, ScheduleExpression, ScheduleExpressionTimezone, FlexibleTimeWindow,
                        ActionAfterCompletion, Target):
        at = re.fullmatch(r"at\((\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)\)", ScheduleExpression)
        assert re.fullmatch(r"[0-9a-zA-Z_.-]{1,64}", Name) and at and ScheduleExpressionTimezone == "UTC"
        if dt.datetime.fromisoformat(at.group(1)).replace(tzinfo=UTC) <= dt.datetime.now(UTC):
            raise error("ValidationException", "CreateSchedule", "in the past")
        if not re.fullmatch(r"arn:aws:iam::\d{12}:role/[\w+=,.@-]+", Target["RoleArn"]):
            raise error("ValidationException", "CreateSchedule", "no role")
        assert Target["Arn"].endswith("aws-sdk:ec2:terminateInstances") and json.loads(Target["Input"])["InstanceIds"]
        if Name in self.schedules:
            raise error("ConflictException", "CreateSchedule")
        self.schedules[Name] = {"Name": Name, "ScheduleExpression": ScheduleExpression, "State": "ENABLED",
                                "ScheduleExpressionTimezone": ScheduleExpressionTimezone,
                                "FlexibleTimeWindow": FlexibleTimeWindow, "Target": Target}

    def get_schedule(self, Name):
        if Name not in self.schedules:
            raise error("ResourceNotFoundException", "GetSchedule")
        return self.schedules[Name]

    def delete_schedule(self, Name):
        if self.schedules.pop(Name, None) is None:
            raise error("ResourceNotFoundException", "DeleteSchedule")

    def list_schedules(self, NamePrefix):
        return {"Schedules": [one for name, one in self.schedules.items() if name.startswith(NamePrefix)]}

    # ---- s3

    def create_bucket(self, Bucket, CreateBucketConfiguration=None):
        assert re.fullmatch(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]", Bucket), Bucket
        asked = (CreateBucketConfiguration or {}).get("LocationConstraint", "us-east-1")
        if asked != self.calling_from:
            raise error("IllegalLocationConstraintException", "CreateBucket")
        if Bucket in self.foreign:
            raise error("BucketAlreadyExists", "CreateBucket")
        if Bucket in self.buckets and asked != "us-east-1":  # there, making one's own bucket again succeeds
            raise error("BucketAlreadyOwnedByYou", "CreateBucket")
        self.regions[Bucket] = asked
        self.buckets.setdefault(Bucket, {})

    def put_bucket_tagging(self, Bucket, Tagging, ExpectedBucketOwner):
        self.owned(Bucket, ExpectedBucketOwner, "PutBucketTagging")
        self.bucket_tags[Bucket] = Tagging["TagSet"]

    def get_bucket_tagging(self, Bucket, ExpectedBucketOwner):
        self.owned(Bucket, ExpectedBucketOwner, "GetBucketTagging")
        if Bucket not in self.bucket_tags:
            raise error("NoSuchTagSet", "GetBucketTagging")
        return {"TagSet": self.bucket_tags[Bucket]}

    def put_bucket_lifecycle_configuration(self, Bucket, LifecycleConfiguration, ExpectedBucketOwner):
        self.owned(Bucket, ExpectedBucketOwner, "PutBucketLifecycleConfiguration")

    def owned(self, bucket, owner, operation):
        """Whose the bucket is, when the request says whose it should be. The kit says so for its ledger, always."""
        assert owner == self.account or (owner is None and bucket != self.ledger), "no owner with a ledger call"
        if owner and bucket in self.foreign:
            raise error("AccessDenied", operation)
        if bucket not in self.buckets:
            raise error("NoSuchBucket", operation)

    def put_object(self, Bucket, Key, Body, IfNoneMatch=None, ExpectedBucketOwner=None):
        self.owned(Bucket, ExpectedBucketOwner, "PutObject")
        assert IfNoneMatch in (None, "*"), "S3 takes nothing else"
        if IfNoneMatch and Key in self.buckets[Bucket]:
            raise error("PreconditionFailed", "PutObject")
        self.buckets[Bucket][Key] = Body

    def get_object(self, Bucket, Key, ExpectedBucketOwner=None):
        self.owned(Bucket, ExpectedBucketOwner, "GetObject")
        if Key not in self.buckets[Bucket]:
            raise error("NoSuchKey", "GetObject")
        return {"Body": io.BytesIO(self.buckets[Bucket][Key])}

    def list_objects_v2(self, Bucket, ExpectedBucketOwner=None):
        self.owned(Bucket, ExpectedBucketOwner, "ListObjectsV2")
        yield {"Contents": [{"Key": key, "Size": len(body)} for key, body in self.buckets[Bucket].items()]}

    def delete_objects(self, Bucket, Delete, ExpectedBucketOwner):
        self.owned(Bucket, ExpectedBucketOwner, "DeleteObjects")
        assert len(Delete["Objects"]) <= 1000
        for one in Delete["Objects"]:
            del self.buckets[Bucket][one["Key"]]
        return {}

    def delete_bucket(self, Bucket, ExpectedBucketOwner):
        self.owned(Bucket, ExpectedBucketOwner, "DeleteBucket")
        if self.buckets[Bucket]:
            raise error("BucketNotEmpty", "DeleteBucket")
        self.bucket_tags.pop(Bucket, None)
        del self.buckets[Bucket]


class Client:
    def __init__(self, aws, name, region):
        self.aws, self.name, self.region = aws, name, region

    def get_paginator(self, operation):
        return Pages(getattr(self, operation))

    def __getattr__(self, operation):
        real = getattr(self.aws, operation)

        def call(**kwargs):
            # A dry run is a call of its own here: what fails or steps in at the start of a host leaves it alone.
            named = "dry_run" if kwargs.get("DryRun") else operation
            self.aws.calls.append(named)
            self.aws.calling_from = self.region
            planned = self.aws.fail.get(named)
            if callable(planned):
                return planned(real, **kwargs)
            if planned:
                raise error(planned, operation)
            return real(**kwargs)

        return call


READS = {"get_caller_identity", "get_cost_and_usage", "describe_instances", "describe_images", "describe_volumes",
         "describe_addresses", "describe_snapshots", "describe_security_groups", "get_console_output", "get_schedule",
         "list_schedules", "get_object", "list_objects_v2", "dry_run"}


def execute(script, aws, monkeypatch):
    """Run a printed script as the script runner does: boto3, no files, and `result` is its last expression."""
    boto3, botocore, exceptions = (types.ModuleType(name) for name in ("boto3", "botocore", "botocore.exceptions"))
    boto3.client, exceptions.ClientError, botocore.exceptions = aws.client, ClientError, exceptions

    def no_files(*args, **kwargs):
        raise AssertionError("the script runner has no files")

    import builtins

    names = {"__builtins__": {**vars(builtins), "open": no_files}, "__name__": "script"}
    with monkeypatch.context() as patch:
        for module in (boto3, botocore, exceptions):
            patch.setitem(sys.modules, module.__name__, module)
        exec(compile(script, "script", "exec"), names)
    json.dumps(names["result"])  # the runner returns it as JSON
    return names["result"]
