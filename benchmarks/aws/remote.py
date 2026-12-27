"""What runs against AWS. Nothing here runs from a laptop: `kit.compose` cuts out the function a command needs, with
everything it uses from this file and guard.py, and prints them as one self-contained script.

The runner those scripts are pasted into allows Python with boto3 and little else, so this file keeps to its rules:
no local files, no tarfile, no subprocess, `boto3.client(name, region_name=...)` with no other argument, and only
the imports in `kit.HEADER`. `tests/test_aws_kit.py` holds every printed script to them.

`P` is the dict of settings the command printed at the top of the script. Every name in AWS is made from it: a
launch has an id (`20270105t1200z`), and its buckets, tags and schedule follow from that id and the round, so two
launches never share a bucket and a script that is run twice cannot start a second host.

The ledger is one small bucket that outlives the launches. It holds a record of every host the kit starts, written
before the start, because EC2 forgets a terminated host within the hour, its tags first, and the bill does not know
of it for a day or more. It also holds a marker, so that a ledger that was emptied is not taken for one with no hosts.
"""
from __future__ import annotations

import datetime
import json
import re
import uuid

import boto3
from botocore.exceptions import ClientError

from aws.guard import (
    BILLING_LAG_HOURS,
    BUDGET_FROM,
    TERMINATE_SLACK_HOURS,
    Refused,
    already_billed,
    check_spend,
    check_total,
    cost_sheet,
    decide,
    hourly_usd,
    live_usd,
    sheet_of,
    still_to_bill,
    tags_of,
    usd,
    utc,
)

PROJECT = "vtop-bench"
LIVE = ("pending", "running", "shutting-down", "stopping", "stopped")
SCRIPT_MAX_AGE_HOURS = 1
# EC2 may not list a host yet that was started a moment ago.
STARTING_MINUTES = 10


# ---------------------------------------------------------------- names and reads


def utc_now():
    return datetime.datetime.now(datetime.timezone.utc)


def client(P, name, region=None):
    return boto3.client(name, region_name=region or P["region"])


def account_id(P):
    return client(P, "sts").get_caller_identity()["Account"]


def bucket_name(P, account):
    """One bucket per launch. The account number is hashed, so the name does not give it away."""
    return f"vtop-bench-{uuid.uuid5(uuid.NAMESPACE_DNS, account).hex[:12]}-{P['round']}-{P['launch']}"


def region_bucket_names(P, account):
    """{region: name} of the buckets a round asks for in named regions (`bucket_regions` in its round file)."""
    digest = uuid.uuid5(uuid.NAMESPACE_DNS, account).hex[:12]
    which = uuid.uuid5(uuid.NAMESPACE_DNS, P["round"]).hex[:6]
    return {region: f"vtop-bench-{digest}-{region}-{P['launch']}-{which}" for region in P.get("bucket_regions", [])}


def schedule_name(instance_id):
    return f"vtop-kill-{instance_id}"


def error_code(error):
    return error.response["Error"]["Code"]


def instances(P, *filters):
    """Every instance the region lists, or those a filter picks, terminated ones included (they stay for an hour)."""
    found = []
    for page in client(P, "ec2").get_paginator("describe_instances").paginate(Filters=list(filters)):
        for reservation in page["Reservations"]:
            found.extend(reservation["Instances"])
    return found


def of_launch(P):
    return instances(P, {"Name": "tag:launch", "Values": [P["launch"]]}, {"Name": "tag:round", "Values": [P["round"]]})


def ended_at(instance):
    """When a terminated instance ended, or None. AWS writes the time into the reason of a host that was terminated
    from outside, "... (2027-01-05 12:00:00 GMT)". For one that shut itself down it may write none."""
    found = re.search(r"\((\d{4}-\d\d-\d\d) (\d\d:\d\d:\d\d) GMT\)", instance.get("StateTransitionReason") or "")
    return utc(f"{found.group(1)}T{found.group(2)}Z", "its end") if found else None


def is_live(instance):
    return instance["State"]["Name"] in LIVE


# ---------------------------------------------------------------- the ledger: a record of every host the kit starts


def ledger_name(account):
    return f"vtop-bench-{uuid.uuid5(uuid.NAMESPACE_DNS, account).hex[:12]}-ledger"


def ledger(account):
    """Where the ledger is. S3 refuses when the bucket of that name is somebody else's."""
    return {"Bucket": ledger_name(account), "ExpectedBucketOwner": account}


# Written when the ledger is made. Without it the ledger was emptied, and what it shows is not every host.
MARKER = "ledger.json"
NO_LEDGER = ("If the kit never started a host in this account, rehearse with --new-ledger, which makes one. If it "
             "did, the ledger was deleted or emptied, and what those hosts cost is no longer known here: find it on "
             "the bill, pass every host of the last 48 hours in --unbilled and every older one in --spent-total, and "
             "only then rehearse with --new-ledger")


def ledger_records(P, account):
    """Every record. A ledger that is missing, emptied or cannot be read refuses: what it would show is not zero."""
    try:
        keys = objects(P, **ledger(account))
        if keys is None:
            raise Refused(f"there is no ledger of the kit's hosts. {NO_LEDGER}")
        if MARKER not in [key for key, _ in keys]:
            raise Refused(f"the ledger of the kit's hosts has lost its marker. {NO_LEDGER}")
        s3 = client(P, "s3")
        records = [json.loads(s3.get_object(Key=key, **ledger(account))["Body"].read()) for key, _ in keys
                   if key != MARKER]
    except (ClientError, ValueError) as problem:
        raise Refused(f"the ledger of the kit's hosts could not be read ({problem}), so what the last hosts cost is "
                      "unknown") from None
    if not all(isinstance(record, dict) and set(RECORD) <= set(record) for record in records):
        raise Refused("the ledger of the kit's hosts holds something that is not a record of a host")
    return records


def new_ledger(P, account):
    """Make the ledger, or give one that was emptied its marker again. Only on the operator's word (--new-ledger)."""
    made = utc_now()
    _, total, unbilled = check_spend(P["spend"], made)
    opening = {"made": f"{made:%Y-%m-%dT%H:%M:%SZ}", "total": total, "unbilled": unbilled}
    try:
        keys = objects(P, **ledger(account))
        if MARKER in [key for key, _ in keys or []]:
            raise Refused("there is a ledger of the kit's hosts already: leave --new-ledger out")
        s3 = client(P, "s3")
        if keys is None:
            s3.create_bucket(Bucket=ledger_name(account), **({} if P["region"] == "us-east-1" else {
                "CreateBucketConfiguration": {"LocationConstraint": P["region"]}}))
        s3.put_object(Key=MARKER, Body=json.dumps(opening).encode(),
                      IfNoneMatch="*", **ledger(account))
    except ClientError as problem:
        raise Refused(f"the ledger of the kit's hosts could not be read or made: {problem}") from None


def opening_balance(P, account, billed_until):
    """The kit has no host records for earlier tests. Keep what was declared when the ledger was opened."""
    try:
        marker = json.loads(client(P, "s3").get_object(Key=MARKER, **ledger(account))["Body"].read())
        made = utc(marker["made"], "when the ledger was made")
        total = usd(marker["total"], "the opening total")
        pending = usd(marker["unbilled"], "the opening unbilled amount")
    except (ClientError, ValueError, KeyError, TypeError) as problem:
        raise Refused(f"the ledger has no readable opening balance ({problem})") from None
    if made < utc(BUDGET_FROM, "the budget's first day"):
        return 0.0, 0.0
    return (total + pending, 0.0) if made <= billed_until else (total, pending)


def keep_record(P, account, record, **condition):
    try:
        client(P, "s3").put_object(Key=f"hosts/{record['token']}.json", Body=json.dumps(record).encode(),
                                   **ledger(account), **condition)
    except ClientError as problem:
        if condition and error_code(problem) == "PreconditionFailed":
            raise
        raise Refused(f"the ledger of the kit's hosts could not be written ({problem}), so the next launch would not "
                      "know of this host") from None


def first_record(P, account, record):
    """Write a record that must not be there yet. From here on it is this run's, and no other run of the same script
    gets past this. The client repeats a request whose answer was lost, and then S3 refuses it for our own record:
    `run` tells that one from another run's."""
    try:
        keep_record(P, account, record, IfNoneMatch="*")
    except ClientError:
        held = [one for one in ledger_records(P, account) if one["token"] == record["token"]]
        if [one["run"] for one in held] != [record["run"]]:
            raise Refused(TWICE) from None


RECORD = ("token", "run", "round", "launch", "region", "instance", "started", "vtop-terminate-at", "vtop-hourly-usd",
          "vtop-extras-usd", "ran", "ended", "buckets", "torn_down")


def new_record(P, token, now, ends, hourly, extras, buckets):
    return {"token": token, "run": uuid.uuid4().hex, "round": P["round"], "launch": P["launch"],
            "region": P["region"], "instance": None, "started": f"{now:%Y-%m-%dT%H:%M:%SZ}",
            "vtop-terminate-at": f"{ends:%Y-%m-%dT%H:%M:%SZ}", "vtop-hourly-usd": f"{hourly:.6f}",
            "vtop-extras-usd": f"{extras:.2f}", "ran": True, "ended": None, "buckets": buckets, "torn_down": None}


def own_records(P, records):
    """The records of the launch a command is about. EC2 lists one region, so in another one its host is not seen."""
    own = [one for one in records if (one["round"], one["launch"]) == (P["round"], P["launch"])]
    for record in own:
        if record["region"] != P["region"]:
            raise Refused(f"this launch is in {record['region']}, and this script looks in {P['region']}: print it "
                          f"again with --region {record['region']}")
    return own


def ends_of(record):
    """(when the host ended, when its buckets were torn down), each None while it has not happened."""
    return [record[key] and utc(record[key], f"{key} of {record['round']}") for key in ("ended", "torn_down")]


def of_record(record, found):
    """The listed instance of a record, or None."""
    for one in found:
        if one["InstanceId"] == record["instance"] or one.get("ClientToken") == record["token"]:
            return one
    return None


def settle(P, account, records, found, now, keep):
    """Give every record of a host that is gone the time it ended, at the latest. With `keep`, write that down, so
    that a host does not seem to have run on until somebody looked. `found` is what one region lists, so the records of
    other regions stay as they are. A host that is listed live has not ended, whatever its record says."""
    for record in records:
        if record["region"] != P["region"]:
            continue
        one = of_record(record, found)
        if one and is_live(one):
            if record["ended"]:
                record.update({"ended": None, "ran": True})
                if keep:
                    keep_record(P, account, record)
            continue
        if record["ended"]:
            continue
        sheet = cost_sheet(record, record["round"])
        if one:
            end = ended_at(one) or now
        elif now - sheet["started"] < datetime.timedelta(minutes=STARTING_MINUTES):
            continue  # it may be starting: it counts until its terminate time
        else:
            end = min(now, sheet["until"] + datetime.timedelta(hours=TERMINATE_SLACK_HOURS))
        record["ended"] = f"{end:%Y-%m-%dT%H:%M:%SZ}"
        if keep:
            keep_record(P, account, record)
    return records


def check_elsewhere(P, records, now):
    """A host of another region is not in this one's list. Past its terminate time, it takes a look there."""
    for record in records:
        late = utc(record["vtop-terminate-at"], "its end") + datetime.timedelta(hours=TERMINATE_SLACK_HOURS)
        if record["region"] != P["region"] and not record["ended"] and now > late:
            raise Refused(f"nobody has seen the host of {record['round']} {record['launch']} end, and it is in "
                          f"{record['region']}: tear that launch down first, with --region {record['region']}")


def ledger_usd(records, billed_until):
    """What the ledger's hosts of this budget cost at most before `billed_until`. The bill holds that by now."""
    return sum(already_billed(cost_sheet(record, record["round"]), billed_until, *ends_of(record))
               for record in records if record["ran"]
               and utc(record["started"], "its start") >= utc(BUDGET_FROM, "the budget's first day"))


def ended_usd(records, found, as_of, billed_until):
    """The most that every host that is gone can still add to figures read at `as_of`."""
    total = 0.0
    for record in records:
        one = of_record(record, found)
        if record["ran"] and not (one and is_live(one)):
            total += still_to_bill(cost_sheet(record, record["round"]), billed_until, *ends_of(record))
    known = [one["InstanceId"] for one in (of_record(record, found) for record in records) if one]
    for one in found:
        if is_live(one) or one["InstanceId"] in known:
            continue
        end = ended_at(one)
        if "vtop-hourly-usd" in tags_of(one):
            total += still_to_bill(sheet_of(one), billed_until, end or sheet_of(one)["until"])
        elif not end or end > as_of:
            when = f"at {end:%H:%M} UTC" if end else "at a time that EC2 does not tell"
            raise Refused(f"the host {one['InstanceId']} ended {when}, and the kit has no record of what it cost. The "
                          "figures were read before that: read them again, with its cost in --unbilled"
                          + ("" if end else ", once EC2 no longer lists it"))
    return total


# ---------------------------------------------------------------- the money, with what AWS says now


def month_to_date(P, now):
    """Cost Explorer's figure for this month. An error is not a zero: it refuses."""
    tomorrow = now + datetime.timedelta(days=1)
    try:
        answer = client(P, "ce").get_cost_and_usage(
            TimePeriod={"Start": f"{now:%Y-%m-01}", "End": f"{tomorrow:%Y-%m-%d}"},
            Granularity="MONTHLY", Metrics=["UnblendedCost"])
        costs = [row["Total"]["UnblendedCost"] for row in answer["ResultsByTime"]]
        if any(cost["Unit"] != "USD" for cost in costs):
            raise Refused("Cost Explorer did not return USD")
        amounts = [usd(cost["Amount"], "the Cost Explorer amount") for cost in costs]
    except (ClientError, KeyError, ValueError, TypeError) as problem:
        raise Refused(f"Cost Explorer did not give the month's spend ({problem}); an unknown figure never counts as "
                      "zero") from None
    if not amounts:
        raise Refused("Cost Explorer answered with no figure for this month; an unknown figure never counts as zero")
    return usd(sum(amounts), "the Cost Explorer total")


def judge_money(P, account, now, found, records, hours, hourly, extras):
    """guard.decide on the higher of the operator's figures and AWS's, with every host the region lists and every host
    the ledger holds. `records` is settled."""
    month, total, unbilled = check_spend(P["spend"], now)
    as_of = min(now, utc(P["spend"]["as_of"], "the time the spend was read"))
    billed_until = as_of - datetime.timedelta(hours=BILLING_LAG_HOURS)
    check_elsewhere(P, records, now)
    opening, pending = opening_balance(P, account, billed_until)
    check_total(total, opening + ledger_usd(records, billed_until))
    unbilled = max(unbilled, pending)
    billed = month_to_date(P, now)
    # What Cost Explorer has beyond the operator's figure is counted against the round too.
    total += max(0.0, billed - month)
    month = max(month, billed)
    # The operator's figure is for what the kit did not start, so the two are added.
    unbilled += ended_usd(records, found, as_of, billed_until)
    live = live_usd([one for one in found if is_live(one)], billed_until, now)
    return decide(month=month, total=total, unbilled=unbilled, live=live, hours=hours, min_hours=P["min_hours"],
                  fit=P["fit"], hourly=hourly, extras=extras, caps=P["caps"], approved_month=P["approved_month"])


# ---------------------------------------------------------------- one host with both failsafes


def machine_image(P):
    """The newest Ubuntu 24.04 image of the owner the operator trusts ("amazon" is AWS's own alias)."""
    found = client(P, "ec2").describe_images(Owners=[P["image_owner"]], Filters=[
        {"Name": "name", "Values": ["*ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*"]},
        {"Name": "state", "Values": ["available"]}])["Images"]
    if not found:
        raise Refused(f"no Ubuntu 24.04 image from owner {P['image_owner']!r}: pass --image-owner (README.md)")
    return max(found, key=lambda image: image["CreationDate"])


def render(template, values):
    """The user-data with every @NAME@ filled in, or a refusal."""
    for key, value in values.items():
        template = template.replace(f"@{key}@", str(value))
    left = sorted(set(re.findall(r"@[A-Z_]+@", template)))
    if left:
        raise Refused(f"the user-data still has {', '.join(left)}")
    if len(template.encode()) > 16384:
        raise Refused(f"the user-data is {len(template.encode())} bytes, over EC2's 16384")
    return template


def termination(P, account, instance_id, at):
    """The EventBridge schedule that terminates the host from outside, whatever the host is doing."""
    if not P["terminator_role"]:
        raise Refused("no role for the EventBridge terminate: a host without it is not launched")
    return {"Name": schedule_name(instance_id), "ScheduleExpression": f"at({at:%Y-%m-%dT%H:%M:%S})",
            "ScheduleExpressionTimezone": "UTC", "FlexibleTimeWindow": {"Mode": "OFF"},
            "ActionAfterCompletion": "DELETE",
            "Target": {"Arn": "arn:aws:scheduler:::aws-sdk:ec2:terminateInstances",
                       "RoleArn": f"arn:aws:iam::{account}:role/{P['terminator_role']}",
                       "Input": json.dumps({"InstanceIds": [instance_id]})}}


def check_failsafes(host, on_host_minutes, event_minutes):
    """Refuse a host that lacks either failsafe, before it is asked for.

    On the host, a service powers it off at a deadline, or when the gate has not passed in time, and a power-off must
    terminate it. From outside, a schedule terminates it later than that (`termination`, made and read back right
    after the launch)."""
    text = host["UserData"]
    deadline = re.search(r"^VTOP_DEADLINE_MINUTES=(\d+)$", text, re.M)
    if not deadline or int(deadline.group(1)) != on_host_minutes or on_host_minutes < 1:
        raise Refused("the user-data sets no on-host deadline: a host without it is not launched")
    script = re.search(r"^cat > /usr/local/sbin/vtop-deadline\.sh <<'X'\n(.*?)^X$", text, re.M | re.S)
    if not script or not re.search(r"^systemctl poweroff$", script.group(1), re.M):
        raise Refused("the user-data has no on-host deadline that powers the host off: the host is not launched")
    if not re.search(r"^VTOP_GATE_MINUTES=[1-9]\d*$", text, re.M) or "/etc/vtop/gate-by" not in script.group(1):
        raise Refused("the user-data does not end a first boot that hangs: the host is not launched")
    if not re.search(r"^systemctl enable --now vtop-deadline\.service$", text, re.M):
        raise Refused("the user-data never starts its on-host deadline: the host is not launched")
    unit = re.search(r"^cat > /etc/systemd/system/vtop-deadline\.service <<'X'\n(.*?)^X$", text, re.M | re.S)
    if not unit or not {"Restart=always", "StartLimitIntervalSec=0"} <= set(unit.group(1).splitlines()):
        raise Refused("the on-host deadline is not started again whenever it ends: the host is not launched")
    if host.get("InstanceInitiatedShutdownBehavior") != "terminate":
        raise Refused("a power-off would stop the host and not terminate it: the host is not launched")
    if not event_minutes > on_host_minutes:
        raise Refused("the EventBridge terminate has to come after the on-host deadline")


def host_request(P, image, userdata, disks, tags, key):
    """The run_instances arguments of every host the kit starts."""
    names = [{"Key": name, "Value": str(value)} for name, value in tags.items()]
    devices = [image["RootDeviceName"], "/dev/sdf"]
    return {
        "ImageId": image["ImageId"], "InstanceType": P["instance_type"], "MinCount": 1, "MaxCount": 1,
        "UserData": userdata, "InstanceInitiatedShutdownBehavior": "terminate", "ClientToken": key,
        "MetadataOptions": {"HttpTokens": "required", "HttpEndpoint": "enabled", "HttpPutResponseHopLimit": 1},
        "BlockDeviceMappings": [
            {"DeviceName": device, "Ebs": {"VolumeSize": size, "VolumeType": "gp3", "DeleteOnTermination": True,
                                           "Encrypted": True}}
            for device, size in zip(devices, disks) if size],
        "TagSpecifications": [{"ResourceType": kind, "Tags": names} for kind in ("instance", "volume")]}


def ask_ec2(P, request):
    """None when EC2 would start this host, or what it said instead. A dry run starts nothing."""
    try:
        client(P, "ec2").run_instances(DryRun=True, **request)
    except ClientError as error:
        if error_code(error) == "DryRunOperation":
            return None
        return f"{error_code(error)}: {error.response['Error']['Message'][:200]}"
    return "EC2 did not answer the dry run as one"


def check_start(P, request):
    """Refuse a host that EC2 would not start, before anything is made for it."""
    said = ask_ec2(P, request)
    if not said:
        return
    profile = request.get("IamInstanceProfile", {}).get("Name")
    why = "EC2 did not say whether it would start the host"
    if said.startswith("UnauthorizedOperation"):
        why = (f"the account does not let you start a {request['InstanceType']}"
               + (f" with the instance profile {profile}" if profile else "")
               + ". A policy may refuse the instance type"
               + (", or you may not pass the profile's role" if profile else "")
               + " (README.md, What the account needs)")
    raise Refused(f"nothing was made: {why}. The dry run said: {said}")


def closed_group(P):
    """A security group with no inbound rule. The queue needs none: it is driven by user-data and a bucket."""
    ec2 = client(P, "ec2")
    name = "vtop-bench-noingress"
    found = ec2.describe_security_groups(Filters=[{"Name": "group-name", "Values": [name]}])["SecurityGroups"]
    if found and found[0]["IpPermissions"]:
        raise Refused(f"the security group {name} has inbound rules; remove them")
    if found:
        return found[0]["GroupId"]
    return ec2.create_security_group(GroupName=name, Description="no inbound")["GroupId"]


def end_host(P, instance_id):
    """Terminate, and say so. The schedule is deleted only once AWS says that the host is going."""
    answer = client(P, "ec2").terminate_instances(InstanceIds=[instance_id])
    state = answer["TerminatingInstances"][0]["CurrentState"]["Name"]
    if state in ("shutting-down", "terminated"):
        try:
            client(P, "scheduler").delete_schedule(Name=schedule_name(instance_id))
        except ClientError as error:
            if error_code(error) != "ResourceNotFoundException":
                raise
    return state


def start_host(P, account, request, event_minutes, recheck, record):
    """Start one host and give it its EventBridge terminate. Any failure on the way terminates what was started.

    `record` is in the ledger already. `recheck(instance_id)` runs once the host exists: another launch may have passed
    the same money check a moment earlier."""
    ec2 = client(P, "ec2")
    schedules = client(P, "scheduler")
    started, answered = [], False
    try:
        try:
            answer = ec2.run_instances(**request)["Instances"][0]
            answered = True
        except ClientError as error:
            # AWS said no, so this call started nothing. A fault on its side leaves that open, but for want of capacity.
            answered = error_code(error) in NO_CAPACITY or error.response.get(
                "ResponseMetadata", {}).get("HTTPStatusCode", 400) < 500
            if error_code(error) in ("IdempotentParameterMismatch", "IdempotentInstanceTerminated"):
                raise Refused(TWICE) from None
            raise
        if answer["State"]["Name"] not in ("pending", "running"):
            raise Refused(TWICE)
        started = [answer["InstanceId"]]
        record["instance"] = started[0]
        at = utc(record["started"], "the launch time") + datetime.timedelta(minutes=event_minutes)
        wanted = termination(P, account, started[0], at)
        try:
            schedules.create_schedule(**wanted)
        except ClientError as error:
            if error_code(error) != "ConflictException":
                raise
            # A matching name alone proves neither that the schedule works nor that this is a duplicate.
            if any(one["token"] == record["token"] and one["run"] != record["run"]
                   and one["instance"] == started[0] for one in ledger_records(P, account)):
                raise Refused(TWICE) from None
        kept = schedules.get_schedule(Name=wanted["Name"])
        if (kept["State"] != "ENABLED"
                or any(kept.get(key) != wanted[key] for key in ("ScheduleExpression", "ScheduleExpressionTimezone",
                                                                "FlexibleTimeWindow"))
                or any(kept["Target"].get(key) != value for key, value in wanted["Target"].items())):
            raise Refused("the EventBridge terminate was not kept as asked for")
        keep_record(P, account, record)
        recheck(started[0])
        return started[0], kept["ScheduleExpression"]
    except Exception as problem:
        if str(problem) == TWICE:
            raise
        # An answer that was lost may still have started a host: look for it by its launch, whatever the answer was.
        if not started:
            started = [one["InstanceId"] for one in of_launch(P)
                       if is_live(one) and request["ClientToken"] == one.get("ClientToken")]
        left = []
        for instance_id in started:
            try:
                if end_host(P, instance_id) not in ("shutting-down", "terminated"):
                    left.append(instance_id)
            except Exception as second:  # the first problem matters more, and the host must be named
                left.append(f"{instance_id} ({second})")
        if left:
            raise RuntimeError(f"TERMINATE BY HAND NOW: {left}. The launch failed: {problem}") from problem
        if answered and not started:
            never_ran(P, account, record)
        raise


TWICE = ("this script was already run: its host is running, or has ended. Watch that launch; to start again, print a "
         "new script")


# EC2 sends these with a 500-series status, as it does its own faults ("Error codes for the Amazon EC2 API", server
# errors). They are an answer all the same: nothing was started.
NO_CAPACITY = ("InsufficientInstanceCapacity", "InsufficientAddressCapacity", "InsufficientVolumeCapacity",
               "InsufficientReservedInstanceCapacity", "InsufficientHostCapacity", "InsufficientCapacity")


def never_ran(P, account, record):
    """No host came of this record, so it costs nothing. Its buckets stay on it until they are torn down. Only for a
    record this run made (`first_record`): another run's may stand for a live host."""
    record.update({"ended": record["started"], "ran": False})
    keep_record(P, account, record)


# ---------------------------------------------------------------- the commands


def make_bucket(P, account, record, where, name):
    """Only a successful creation and a unique tag put a bucket on the list that teardown may delete."""
    region = where.split()[0]
    # In us-east-1 CreateBucket may succeed for an existing bucket of this account.
    if objects(P, name, region, ExpectedBucketOwner=account) is not None:
        raise Refused(f"the bucket in {region} already exists: make a new launch")
    s3 = client(P, "s3", region)
    location = {} if region == "us-east-1" else {"CreateBucketConfiguration": {"LocationConstraint": region}}
    s3.create_bucket(Bucket=name, **location)
    s3.put_bucket_tagging(Bucket=name, ExpectedBucketOwner=account, Tagging={"TagSet": [
        {"Key": "project", "Value": PROJECT}, {"Key": "round", "Value": P["round"]},
        {"Key": "launch", "Value": P["launch"]}, {"Key": "run", "Value": record["run"]}]})
    record["buckets"][where] = name
    keep_record(P, account, record)
    try:
        expiry = {"ID": "expire", "Status": "Enabled", "Filter": {"Prefix": ""}, "Expiration": {"Days": 30},
                  "AbortIncompleteMultipartUpload": {"DaysAfterInitiation": 1}}
        s3.put_bucket_lifecycle_configuration(Bucket=name, ExpectedBucketOwner=account,
                                              LifecycleConfiguration={"Rules": [expiry]})
    except ClientError as error:
        return f"no expiry on the bucket in {region}: {error_code(error)}"
    return None


def launch(P):
    """Start the round's host, or say why not. With `P["dry"]`, everything but the start."""
    now = utc_now()
    age = (now - utc(P["made_at"], "the time this script was made")).total_seconds() / 3600
    if not -0.1 <= age <= SCRIPT_MAX_AGE_HOURS:
        raise Refused(f"this script was made {age:.1f} h ago; make a new one, with today's figures")
    account = account_id(P)
    found = instances(P)
    if any(tags_of(one).get("round") == P["round"] and is_live(one) for one in found):
        raise Refused(f"the round {P['round']} already has a host; watch it or stop it")
    token = f"{P['round']}-{P['launch']}"
    records = settle(P, account, ledger_records(P, account), found, now, keep=not P["dry"])
    if any(record["token"] == token for record in records):
        raise Refused(TWICE)
    hourly = hourly_usd(P["region"], P["instance_type"], P["root_gib"] + P["data_gib"])
    figures = judge_money(P, account, now, found, records, P["hours"], hourly, P["extras_usd"])
    event_minutes = figures["hours"] * 60
    on_host_minutes = event_minutes - 60
    bucket = bucket_name(P, account)
    image = machine_image(P)
    region_buckets = region_bucket_names(P, account)
    userdata = render(P["userdata"], {**P["values"], "BUCKET": bucket, "DEADLINE_MINUTES": on_host_minutes,
                                      "REGION_BUCKETS": ",".join("=".join(one) for one in region_buckets.items())})
    ends = now + datetime.timedelta(minutes=event_minutes)
    tags = {"project": PROJECT, "round": P["round"], "launch": P["launch"], "Name": f"vtop-{P['round']}",
            "vtop-hourly-usd": f"{hourly:.6f}", "vtop-extras-usd": f"{P['extras_usd']:.2f}",
            "vtop-terminate-at": f"{ends:%Y-%m-%dT%H:%M:%SZ}"}
    request = host_request(P, image, userdata, (P["root_gib"], P["data_gib"]), tags, token)
    request["IamInstanceProfile"] = {"Name": P["instance_profile"]}
    check_failsafes(request, on_host_minutes, event_minutes)
    termination(P, account, "i-check", ends)
    told = {"round": P["round"], "launch": P["launch"], "tag": P["values"]["TAG"], "money": figures,
            "on_host_deadline_hours": on_host_minutes / 60, "image": image["Name"], "bucket": bucket,
            "region_buckets": region_buckets}
    if P["dry"]:
        said = ask_ec2(P, request)
        return {**told, "run_instances": said or "DryRunOperation", "would_launch": said is None}

    check_start(P, request)
    try:
        request["SecurityGroupIds"] = [closed_group(P)]
    except ClientError as error:  # the default group lets nothing in from outside the group either
        told["security_group"] = f"the default one: {error_code(error)}"

    record = new_record(P, token, now, ends, hourly, P["extras_usd"], {})
    first_record(P, account, record)
    try:
        for where, name in {f"{P['region']} results": bucket, **region_buckets}.items():
            warning = make_bucket(P, account, record, where, name)
            if warning:
                told["bucket_warning"] = warning
    except (ClientError, Refused):
        never_ran(P, account, record)
        raise

    def recheck(own):
        others = [one for one in instances(P) if one["InstanceId"] != own]
        latest = [one for one in ledger_records(P, account) if one["token"] != token]
        settle(P, account, latest, others, utc_now(), keep=False)
        # Each launch has written its host down before it looks, so of two at once at least one finds the other.
        if (any(tags_of(one).get("round") == P["round"] and is_live(one) for one in others)
                or any(one["round"] == P["round"] and one["instance"] and not one["ended"] for one in latest)):
            raise Refused(f"another launch of {P['round']} started a host at the same time, so this one was ended. "
                          "Watch the other one; if it was ended too, print a new script")
        judge_money({**P, "fit": False}, account, utc_now(), others, latest, figures["hours"], hourly, P["extras_usd"])

    instance_id, at = start_host(P, account, request, event_minutes, recheck, record)
    try:
        if P["stop_after"] is not None:  # before the host may start, so that it cannot miss it
            told.update(stop_after(P))
        # The host does no work before it reads this: it proves that the terminate from outside exists.
        client(P, "s3").put_object(Bucket=bucket, Key=f"control/armed-{instance_id}", Body=at.encode())
    except Exception:
        end_host(P, instance_id)
        raise
    return {**told, "launched": True, "instance": instance_id, "eventbridge_terminate": at}


def rehearse(P):
    """Two small hosts that prove the two failsafes, each with the other one as its backstop.

    `onhost` has to end by its own deadline after 5 minutes; its schedule fires after an hour. `schedule` has to be
    terminated from outside after 8 minutes; its own deadline is two hours away. EC2 is asked about both before the
    ledger is touched."""
    now = utc_now()
    account = account_id(P)
    hourly = hourly_usd(P["region"], P["instance_type"], P["root_gib"])
    found = instances(P)
    if any(tags_of(one).get("round") == P["round"] and is_live(one) for one in found):
        raise Refused("a rehearsal is already running")
    image = machine_image(P)
    hosts = []
    for name, on_host, event in (("onhost", 5, 60), ("schedule", 119, 8)):
        ends = now + datetime.timedelta(minutes=max(event, on_host))
        tags = {"project": PROJECT, "round": P["round"], "launch": P["launch"], "Name": name,
                "vtop-hourly-usd": f"{hourly:.6f}", "vtop-extras-usd": "0.00",
                "vtop-terminate-at": f"{ends:%Y-%m-%dT%H:%M:%SZ}"}
        token = f"{P['round']}-{P['launch']}-{name}"
        # The limit on the gate lies beyond both ends, so that it cannot be what ends a host here.
        text = render(P["userdata"], {"DEADLINE_MINUTES": on_host, "GATE_MINUTES": 180})
        request = host_request(P, image, text, (P["root_gib"], 0), tags, token)
        check_failsafes(request, on_host, max(event, on_host + 1))
        termination(P, account, "i-check", ends)
        check_start(P, request)
        hosts.append((name, token, ends, event, request))
    told = {"launch": P["launch"], "hosts": {}}
    if P["new_ledger"]:
        new_ledger(P, account)
        told["ledger"] = ("new: the opening total and unbilled amount are recorded. Earlier spend awaiting billing "
                          "has to be in --unbilled, and after 48 hours in --spent-total")
    records = settle(P, account, ledger_records(P, account), found, now, keep=True)
    if any(record["launch"] == P["launch"] and record["round"] == P["round"] for record in records):
        raise Refused(TWICE)
    judge_money(P, account, now, found, records, 2, 2 * hourly, 0.0)
    for name, token, ends, event, request in hosts:
        record = new_record(P, token, now, ends, hourly, 0.0, {})
        first_record(P, account, record)
        told["hosts"][name] = start_host(P, account, request, event, lambda own: None, record)
    return told


def rehearsal(P):
    """Did each failsafe end its host, in the way and at the time it should?

    The hosts are found by the id in the ledger, since a terminated host loses its tags. For a host that shut itself
    down AWS may record no time. Then the time of this look stands in for it, so look 15 to 20 minutes after."""
    want = {"onhost": ("Client.InstanceInitiatedShutdown", 5, 20), "schedule": ("Client.UserInitiatedShutdown", 7, 20)}
    told = {"passed": True}
    now = utc_now()
    account = account_id(P)
    records = {record["token"]: record for record in ledger_records(P, account)}
    found = instances(P)
    for name, (reason, earliest, latest) in want.items():
        record = records.get(f"{P['round']}-{P['launch']}-{name}")
        one = of_record(record, found) if record else None
        if not one:
            told[name], told["passed"] = "not listed: no such rehearsal, or it ended over an hour ago", False
            continue
        state, code, end = one["State"]["Name"], (one.get("StateReason") or {}).get("Code"), ended_at(one)
        minutes = ((end or now) - one["LaunchTime"]).total_seconds() / 60
        ok = state == "terminated" and code == reason and earliest <= minutes <= latest
        told[name] = {"ok": ok, "state": state, "reason": code, "minutes": round(minutes, 1), "wanted": reason}
        if state == "terminated" and not end:
            told[name]["note"] = ("AWS recorded no time for its end, so this is the time of this look. Over 20 it "
                                  "proves nothing: rehearse again and look 15 to 20 minutes after")
        told["passed"] = told["passed"] and ok
    return told


def text_of(P, bucket, key, last=4000):
    try:
        return client(P, "s3").get_object(Bucket=bucket, Key=key)["Body"].read().decode(errors="replace")[-last:]
    except ClientError as error:
        return None if error_code(error) in ("NoSuchKey", "NoSuchBucket") else f"could not be read: {error}"


def objects(P, Bucket, region=None, **owner):
    """[(key, bytes)] of a bucket. None when there is no bucket."""
    found = []
    try:
        for page in client(P, "s3", region).get_paginator("list_objects_v2").paginate(Bucket=Bucket, **owner):
            found.extend((entry["Key"], entry["Size"]) for entry in page.get("Contents", []))
    except ClientError as error:
        if error_code(error) == "NoSuchBucket":
            return None
        raise
    return found


def hosts_of(P, account, now):
    """([(instance or None, state, dollars or None)], [alert]) of a launch's hosts: at most this is owed, from the start
    to now or to the end, with the round's fixed extras. A host that EC2 no longer lists is known from the ledger. One
    that the ledger does not know, or a ledger that cannot be read, does not hide a host: EC2 has its tags."""
    out, alerts, records = [], [], []
    found = instances(P)
    try:
        records = ledger_records(P, account)
    except Refused as why:
        alerts.append(f"NO LEDGER, so the hosts here are only those that EC2 lists with their tags. {why}")
    records = [one for one in settle(P, account, own_records(P, records), found, now, keep=False) if one["ran"]]
    for record in records:
        one, sheet = of_record(record, found), cost_sheet(record, record["round"])
        out.append((one, one["State"]["Name"] if one else "no longer listed",
                    cost_so_far(sheet, ends_of(record)[0] or now)))
    known = [one["InstanceId"] for one, _, _ in out if one]
    for one in found:
        tags = tags_of(one)
        if (tags.get("round"), tags.get("launch")) != (P["round"], P["launch"]) or one["InstanceId"] in known:
            continue
        try:
            cost = cost_so_far(sheet_of(one), now)
        except Refused:
            cost = None
        out.append((one, one["State"]["Name"], cost))
        alerts.append("the ledger does not know this host: from its end on, count its cost in --unbilled")
    if not out and not alerts:
        alerts.append("the ledger has no host of this launch: it never started")
    return out, alerts


def cost_so_far(sheet, end):
    return round(still_to_bill(sheet, sheet["started"], end), 2)


def watch(P):
    """Read only: the host, its two failsafes, its status lines and rows, and what needs a person."""
    now = utc_now()
    account = account_id(P)
    bucket = bucket_name(P, account)
    keys = objects(P, bucket)
    status = text_of(P, bucket, "out/status.txt")
    told = {"hosts": [], "alerts": [], "status": status, "objects": len(keys or []),
            "bytes": sum(size for _, size in keys or []), "rows": {}}
    for key, _ in keys or []:
        if key.endswith(".csv") and key.count("/") == 2:
            told["rows"][key] = (text_of(P, bucket, key, 10_000_000) or "").count("\n") - 1
    hosts, told["alerts"] = hosts_of(P, account, now)
    for one, state, cost in hosts:
        host = {"state": state, "cost_so_far_usd": cost}
        told["hosts"].append(host)
        if one is None:
            told["alerts"].append("EC2 no longer lists the host: it ended more than an hour ago")
            continue
        minutes = (now - one["LaunchTime"]).total_seconds() / 60
        host.update({"why": one.get("StateTransitionReason"), "minutes": round(minutes)})
        if not is_live(one):
            continue
        try:
            kept = client(P, "scheduler").get_schedule(Name=schedule_name(one["InstanceId"]))
            host["eventbridge_terminate"] = f"{kept['ScheduleExpression']} {kept['State']}"
            if kept["State"] != "ENABLED":
                told["alerts"].append("the EventBridge terminate is not enabled: stop the host now")
        except ClientError as error:
            if error_code(error) == "ResourceNotFoundException":
                told["alerts"].append("the host has NO EventBridge terminate: stop it now")
            else:
                told["alerts"].append(f"the EventBridge terminate could not be read: {error}")
        if status is None and minutes > 15:
            told["alerts"].append("no status after 15 minutes: read the console text below, then stop the host")
            told["console"] = client(P, "ec2").get_console_output(
                InstanceId=one["InstanceId"]).get("Output", "")[-3000:]
        elif minutes > 60 and "GATE PASS" not in (text_of(P, bucket, "out/status.txt", 1_000_000) or ""):
            told["alerts"].append("no GATE PASS after 60 minutes: stop the host")
    return told


def stop_after(P):
    """Ask the queue to end after stage number `P["stop_after"]`. It reads this before each stage."""
    bucket = bucket_name(P, account_id(P))
    client(P, "s3").put_object(Bucket=bucket, Key="control/stop-after", Body=str(P["stop_after"]).encode())
    return {"stop_after": P["stop_after"]}


def stop_now(P):
    """Terminate the launch's hosts. What was uploaded stays."""
    live = [one["InstanceId"] for one in of_launch(P) if is_live(one)]
    if not live:
        raise Refused(f"nothing was stopped: {P['region']} lists no live host of this launch. It has ended, or it is "
                      "in another region (--region)")
    return {instance_id: end_host(P, instance_id) for instance_id in live}


def listing(P):
    """Read only: every object of the launch, for collect.py."""
    account = account_id(P)
    bucket = bucket_name(P, account)
    keys = objects(P, bucket)
    if keys is None:
        raise Refused("the launch has no bucket: it was torn down, or the launch id is wrong")
    hosts, alerts = hosts_of(P, account, utc_now())
    return {"round": P["round"], "launch": P["launch"], "bucket": bucket, "objects": keys, "alerts": alerts,
            "hosts": [{"state": state, "cost_usd": cost} for _, state, cost in hosts]}


def empty_and_delete(P, account, region, bucket, keys):
    s3 = client(P, "s3", region)
    for start in range(0, len(keys), 1000):
        some = [{"Key": key} for key, _ in keys[start:start + 1000]]
        gone = s3.delete_objects(Bucket=bucket, ExpectedBucketOwner=account, Delete={"Objects": some})
        if gone.get("Errors"):
            raise RuntimeError(f"objects were not deleted: {gone['Errors'][:3]}")
    s3.delete_bucket(Bucket=bucket, ExpectedBucketOwner=account)


def is_of(P, account, region, bucket, record, keys):
    """Whether the bucket is the one that this record's launch made: by its unique run tag, or, for an operator that may
    not read tags, by the object that only the launch writes, whose name is the id of the record's host."""
    try:
        tags = client(P, "s3", region).get_bucket_tagging(Bucket=bucket, ExpectedBucketOwner=account)
    except ClientError as error:
        if error_code(error) != "AccessDenied":
            raise
        if record["instance"] and any(key == f"control/armed-{record['instance']}" for key, _ in keys):
            return True
        raise Refused(f"this operator may not read the tags of the bucket in {region} (s3:GetBucketTagging), and the "
                      "bucket does not hold the launch's own object; nothing was deleted") from error
    return {"Key": "run", "Value": record["run"]} in tags["TagSet"]


def teardown(P):
    """Delete the launch's buckets, once the host is gone and the bucket of results holds exactly what was checked.

    The buckets in other regions hold the round's test objects and no result. Check the names, owner and unique run
    tags of every bucket before deleting anything."""
    now = utc_now()
    account = account_id(P)
    records = ledger_records(P, account)
    own = own_records(P, records)
    if not own:
        raise Refused("the ledger has no record of this launch, so nobody knows in which region its host is. Nothing "
                      "was deleted. If the ledger was lost, make sure that the host is gone, and delete the buckets by "
                      "hand")
    found = instances(P)
    settle(P, account, records, found, now, keep=True)
    gone = [one["InstanceId"] for one in found if one["State"]["Name"] == "terminated"]
    left = [one for one in of_launch(P) if one["InstanceId"] not in gone]
    if left or any(not one["ended"] for one in own):
        raise Refused("a host of this launch is not terminated yet; stop it first")
    bucket = bucket_name(P, account)
    results = f"{P['region']} results"
    checked = {}
    for record in own:
        for where, name in record["buckets"].items():
            expected = bucket
            if where != results:
                expected = region_bucket_names({**P, "bucket_regions": [where]}, account)[where]
            if name != expected:
                raise Refused("the ledger names a bucket that is not this launch's; nothing was deleted")
            region = where.split()[0]
            keys = objects(P, name, region, ExpectedBucketOwner=account)
            if keys is not None:
                if not is_of(P, account, region, name, record, keys):
                    raise Refused(f"the bucket in {region} is not this launch's; nothing was deleted")
                now_holds = [len(keys), sum(size for _, size in keys)]
                if where == results and now_holds != P["checked"]:
                    raise Refused(f"the bucket holds {now_holds} (objects, bytes) and {P['checked']} were checked: "
                                  "collect again")
            checked[where] = (name, keys)
    told = {"bucket": "was already gone", "region_buckets": {}}
    for where, (name, keys) in checked.items():
        if keys is not None:
            empty_and_delete(P, account, where.split()[0], name, keys)
        state = "deleted" if keys is not None else "was already gone"
        if where == results:
            told["bucket"] = state
        else:
            told["region_buckets"][where] = state
    for record in own:
        record["torn_down"] = f"{utc_now():%Y-%m-%dT%H:%M:%SZ}"
        keep_record(P, account, record)
    return {**told, "left": leftovers(P, account)}


def leftovers(P, account):
    """What still costs money: what the region holds, and the buckets of every launch in the ledger, in any region. A
    list that cannot be read says so; it is never shown as empty."""
    ec2, schedules = client(P, "ec2"), client(P, "scheduler")
    reads = {
        "instances": lambda: [f"{tags_of(one).get('round')}: {one['State']['Name']}" for one in instances(P)
                              if one["State"]["Name"] != "terminated"],
        "volumes": lambda: [f"{one['VolumeId']}: {one['Size']} GiB {one['State']}"
                            for one in ec2.describe_volumes()["Volumes"]],
        "elastic_ips": lambda: [one["PublicIp"] for one in ec2.describe_addresses()["Addresses"]],
        "snapshots": lambda: [one["SnapshotId"] for one in ec2.describe_snapshots(OwnerIds=["self"])["Snapshots"]],
        "schedules": lambda: [one["Name"] for one in
                              schedules.list_schedules(NamePrefix="vtop-kill-")["Schedules"]],
    }
    told = {}
    for name, read in reads.items():
        try:
            told[name] = read()
        except ClientError as error:
            told[name] = f"NOT CHECKED: {error_code(error)}"
    told["buckets"] = []
    for record in ledger_records(P, account):
        for where, bucket in ({} if record["torn_down"] else record["buckets"]).items():
            what = f"{record['round']} {record['launch']} {where}"
            try:
                keys = objects(P, bucket, where.split()[0])
                if keys is not None:
                    told["buckets"].append(f"{what}: {len(keys)} objects")
            except ClientError as error:
                told["buckets"].append(f"{what}: NOT CHECKED: {error_code(error)}")
    return told


def run(entry, P):
    """The command's answer, or {"refused": why}. Anything else that goes wrong is raised."""
    try:
        return entry(P)
    except Refused as why:
        return {"refused": str(why)}
