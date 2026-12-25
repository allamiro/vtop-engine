"""The money guard: what a host can cost at worst, and whether there is room for it.

Standard library only, and no AWS call. `launch.py --dry-run` calls it on the operator's figures alone. The printed
launch script carries the same functions and calls them again with what AWS says at that moment (`remote.py`), so
the rule that is tested is the rule that runs.

The rule. A host starts only when

    not yet billed + the most every live host can still add + the most this host can cost
        <= min(month cap - month to date, total cap - round so far)

"Not yet billed" and "can still add" exist because a bill lags. A host's cost is taken to be in the figures only for
the time before `BILLING_LAG_HOURS` before they were read. Every hour after that is counted here, at the full rate, up
to the host's end, or up to the moment the EventBridge schedule terminates it.

A figure that is missing, not a number, from another month or older than `MAX_SPEND_AGE_HOURS` refuses the launch.
It never counts as zero. The three limits are the owner's: a flag can lower them and nothing can raise them.
"""
from __future__ import annotations

import datetime
import math

# USD per hour, Linux, on demand, read from public price pages in November and December 2026. A type that is not here
# cannot be launched: a host whose price nobody wrote down has no worst cost. Check the price before the first launch of
# a round.
RATES = {
    "us-east-1": {"c6i.4xlarge": 0.680, "c6i.2xlarge": 0.340, "c6a.4xlarge": 0.612, "c6a.2xlarge": 0.306,
                  "m6i.xlarge": 0.192, "t3.micro": 0.0104},
}
IPV4_HOUR = 0.005
GP3_GIB_MONTH = 0.08
HOURS_PER_MONTH = 730
# The schedule may fire a little late, and a host takes some minutes to stop.
TERMINATE_SLACK_HOURS = 0.25
# What is kept of a store so that a row can be counted again (compare_common/row_evidence.py): at most this much per
# row, twice in the bucket (the file and the run's archive) for the 30 days until it expires, and downloaded once each.
EVIDENCE_MIB = 8
S3_GIB_MONTH = 0.023
DOWNLOAD_GIB = 0.09
BILLING_LAG_HOURS = 48
# EC2 lists a terminated host for about an hour. Figures no older than that leave no gap in which a host that the kit
# did not launch could start, end and vanish.
MAX_SPEND_AGE_HOURS = 1
# The owner's limits in USD: a month, all open rounds together, and the month total above which a person decides.
LIMITS = {"month": 80.0, "total": 100.0, "warn": 75.0}
# The total holds for one test budget. When the owner opens another, this becomes its first day: hosts that started
# before it no longer count against the total.
BUDGET_FROM = "2026-12-01T00:00Z"


class Refused(Exception):
    """Nothing was launched, and the message says why."""


def utc(text, what):
    """An ISO 8601 time with a zone, as an aware UTC datetime."""
    try:
        when = datetime.datetime.fromisoformat(str(text).replace("Z", "+00:00"))
    except ValueError:
        raise Refused(f"{what} is {text!r}, not a time such as 2027-01-05T12:00Z") from None
    if when.tzinfo is None:
        raise Refused(f"{what} is {text!r}: give the zone (2027-01-05T12:00Z)")
    return when.astimezone(datetime.timezone.utc)


def usd(value, what):
    """A dollar figure as a finite number that is not negative."""
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise Refused(f"{what} is unknown ({value!r}); an unknown figure never counts as zero") from None
    if not math.isfinite(number) or number < 0:
        raise Refused(f"{what} is {value!r}, not a dollar figure; an unknown figure never counts as zero")
    return number


def limits(caps):
    """The three limits of this launch. Each may be lower than the owner's (`LIMITS`), never higher."""
    asked = {name: usd(caps.get(name), f"the {name} limit") for name in LIMITS}
    for name, limit in LIMITS.items():
        if asked[name] > limit:
            raise Refused(f"the {name} limit is {limit:.0f} USD and can only be lowered, not raised to {asked[name]:g}")
    return asked["month"], asked["total"], asked["warn"]


def hourly_usd(region, instance_type, disk_gib):
    """Everything a running host is billed for by the hour: instance, public IPv4 address, gp3 volumes."""
    rate = RATES.get(region, {}).get(instance_type)
    if rate is None:
        raise Refused(f"no price is written down for {instance_type} in {region} (guard.py, RATES), so its worst "
                      "cost is unknown")
    return rate + IPV4_HOUR + disk_gib * GP3_GIB_MONTH / HOURS_PER_MONTH


def worst_usd(hours, hourly, extras):
    """The most a host can cost: until the EventBridge terminate plus the slack, and the round's fixed extras."""
    return (hours + TERMINATE_SLACK_HOURS) * hourly + extras


def evidence_usd(rows):
    """The most the evidence of so many rows can cost."""
    return rows * EVIDENCE_MIB / 1024 * 2 * (S3_GIB_MONTH + DOWNLOAD_GIB)


def check_spend(spend, now):
    """The operator's figures as (month to date, round so far, not yet billed), or a refusal."""
    as_of = utc(spend.get("as_of"), "the time the spend was read")
    age = (now - as_of).total_seconds() / 3600
    if age > MAX_SPEND_AGE_HOURS:
        raise Refused(f"the spend figures are stale: read {age:.1f} h ago, and {MAX_SPEND_AGE_HOURS} h is the most. "
                      "Read them again")
    if age < -0.1:
        raise Refused(f"the spend figures are dated in the future ({spend.get('as_of')})")
    if (as_of.year, as_of.month) != (now.year, now.month):
        raise Refused("the month-to-date figure is from another month. Read it again")
    return (usd(spend.get("month"), "the month-to-date spend"), usd(spend.get("total"), "the round's spend so far"),
            usd(spend.get("unbilled"), "the other spend that is not on the bill yet"))


def tags_of(instance):
    return {tag["Key"]: tag["Value"] for tag in instance.get("Tags", [])}


def cost_sheet(facts, name):
    """What a host costs, from its tags or from its record: hourly price, fixed extras, start and terminate time."""
    try:
        return {"hourly": usd(facts["vtop-hourly-usd"], f"the hourly cost of {name}"),
                "extras": usd(facts["vtop-extras-usd"], f"the fixed cost of {name}"),
                "started": utc(facts["started"], f"the start of {name}"),
                "until": utc(facts["vtop-terminate-at"], f"the terminate time of {name}")}
    except KeyError as missing:
        raise Refused(f"a host ({name}) has no {missing}, so its worst cost is unknown. Stop it, or give it the tags "
                      "vtop-hourly-usd, vtop-extras-usd and vtop-terminate-at") from None


def sheet_of(instance):
    tags = tags_of(instance)
    return cost_sheet({**tags, "started": instance["LaunchTime"].isoformat()},
                      tags.get("round") or tags.get("Name") or "without a name")


def last_moment(sheet, ended):
    return ended or sheet["until"] + datetime.timedelta(hours=TERMINATE_SLACK_HOURS)


def still_to_bill(sheet, billed_until, ended=None, torn_down=None):
    """The most a host can add to the figures: from `billed_until` (or its start) to its end, or to its terminate time
    while no end is known. Its extras count until its buckets were torn down: storage costs as long as it lasts."""
    hours = (last_moment(sheet, ended) - max(sheet["started"], billed_until)).total_seconds() / 3600
    extras = 0.0 if torn_down and torn_down <= billed_until else sheet["extras"]
    return max(0.0, hours) * sheet["hourly"] + extras


def already_billed(sheet, billed_until, ended=None, torn_down=None):
    """The rest of what a host costs at most: what the figures have to hold by now."""
    hours = (min(last_moment(sheet, ended), billed_until) - sheet["started"]).total_seconds() / 3600
    extras = sheet["extras"] if torn_down and torn_down <= billed_until else 0.0
    return max(0.0, hours) * sheet["hourly"] + extras


def check_total(total, billed):
    """`billed` is what the ledger's hosts cost before the lag. A total below it leaves out a host of the kit."""
    if total < billed - 0.005:
        raise Refused(f"the round's spend so far is given as {total:.2f}, and the ledger holds hosts of this budget "
                      f"that cost up to {billed:.2f} and are older than the bill's lag of {BILLING_LAG_HOURS} h. Pass "
                      f"--spent-total {math.ceil(billed * 100) / 100:.2f} or more")


def live_usd(instances, billed_until, now):
    """The most the live hosts can still add. One past its terminate time proves that a failsafe did not fire."""
    total = 0.0
    for instance in instances:
        sheet = sheet_of(instance)
        total += still_to_bill(sheet, billed_until)
        if now > sheet["until"] + datetime.timedelta(hours=TERMINATE_SLACK_HOURS):
            raise Refused(f"a live host ({tags_of(instance).get('round')}) is past its terminate time: its failsafe "
                          "did not fire. Stop it before anything else is launched")
    return total


def decide(*, month, total, unbilled, live, hours, min_hours, fit, hourly, extras, caps, approved_month):
    """The hours the host gets and the arithmetic behind them, or a refusal that names the hours that would fit.

    `fit` shortens the run to what the money allows, never below `min_hours`. Above `caps["warn"]` in the month a
    person has to have named the amount they accept (`approved_month`); the caps still hold."""
    month_cap, total_cap, warn = limits(caps)
    accepted = warn if approved_month is None else max(warn, usd(approved_month, "the approved month total"))
    room = min(month_cap - month, total_cap - total)
    others = unbilled + live
    limit = min(room, accepted - month) - others
    fits = max(0, math.floor((limit - extras) / hourly - TERMINATE_SLACK_HOURS + 1e-9))
    # A run that is too long to fit is judged at its shortest, so that the refusal below names what blocks it.
    planned = max(min_hours, min(hours, fits)) if fit else hours
    worst = worst_usd(planned, hourly, extras)
    projected = month + others + worst
    figures = {"hours": planned, "longest_that_fits": fits, "this_host_worst": round(worst, 2),
               "live_hosts_can_add": round(live, 2), "not_yet_billed": round(unbilled, 2),
               "month_to_date": round(month, 2), "round_so_far": round(total, 2), "room_under_the_caps": round(room, 2),
               "month_at_worst": round(projected, 2), "hourly_usd": round(hourly, 4)}
    hint = f"The longest run that fits is {fits} h, and this round needs at least {min_hours} h. {figures}"
    if not others + worst <= room:
        raise Refused(f"over the cap: {others:.2f} not yet billed or still running, plus {worst:.2f} for this host at "
                      f"worst, is more than the {room:.2f} left. {hint}")
    if not projected <= accepted:
        raise Refused(f"a person has to decide: the month could reach {projected:.2f}, above {accepted:.2f}. To accept "
                      f"that, pass --approved-month-usd {math.ceil(projected)}. {hint}")
    return figures
