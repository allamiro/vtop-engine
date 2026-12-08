"""Timeout profiles for the failover comparison (#597): one table, rendered into both systems' configs.

A failover time is mostly the failure-detection timeout each system ships with: Kafka's controller fences a
silent broker after `broker.session.timeout.ms` (9 s), a VTOP survivor takes the range once the holder's lease
expires (15 s). Measured at their defaults, the comparison says as much about those two numbers as about either
mechanism, so a second profile gives both systems one detection budget B:

| profile | what it changes |
|---|---|
| `defaults` | nothing: every file is used as committed, every timeout is the shipped one (#595 rule 4) |
| `matched-timeouts` | the settings in `matched_table(B)`, B = 9 s, on both systems |

`render(name)` is the only place a profile becomes configuration. `defaults` renders to nothing: no broker
environment, no client property, no node-config key, no compose override, so a run under it starts from the
committed files byte for byte (`test_defaults_profile_renders_nothing`).

Left at their defaults under both profiles, and recorded: the metadata elections (VTOP Raft 300-600 ms, Kafka
`controller.quorum.election.timeout.ms` 1,000 ms) and the heartbeats.
"""

from __future__ import annotations

import hashlib
import json
from typing import NamedTuple

DEFAULTS = "defaults"
MATCHED = "matched-timeouts"
PROFILES = (DEFAULTS, MATCHED)

# B, the detection budget of `matched-timeouts` (#597 plan D6): Kafka's own KRaft default for the broker
# session, so the Kafka side of the profile moves only what is not already B.
MATCHED_BUDGET_MS = 9_000
# How often a client re-reads metadata with nothing wrong, under the matched profile (Kafka's default is 5 min).
MATCHED_METADATA_MAX_AGE_MS = 5_000
# The JVM producer's delivery.timeout.ms default. It must stay above request.timeout.ms + linger.ms, or the
# client refuses its config; written out so the margin is checked here rather than assumed.
KAFKA_DELIVERY_TIMEOUT_MS = 120_000
# The JVM producer's linger.ms default since Kafka 4.0, which the delivery timeout must also cover.
KAFKA_LINGER_MS = 5

# The VTOP lease agent's own validation (`LeaseAgentConfig::validate`, crates/vtop-node/src/lease_agent.rs),
# mirrored so a profile the node would refuse at startup is refused here first: MIN_ROUND_PAUSE in
# lease_agent.rs, and the skew bound of `lease_skew_bound_ms` in crates/vtop-meta/src/command.rs.
VTOP_MIN_ROUND_PAUSE_MS = 50
VTOP_MIN_LEASE_SKEW_BOUND_MS = 1_000
VTOP_MAX_LEASE_DURATION_MS = 120_000
# The binary's defaults (crates/vtop-node/src/config.rs), what `defaults` runs.
VTOP_DEFAULT_LEASE = {"lease_duration_ms": 15_000, "renew_interval_ms": 5_000, "poll_interval_ms": 2_000}


class Setting(NamedTuple):
    """One row of the profile table: which system, where the setting goes, its key, value and why."""

    system: str  # "kafka" or "vtop"
    target: str  # "broker", "client", "node", "driver"
    key: str
    value: int
    derivation: str


class Profile(NamedTuple):
    name: str
    budget_ms: int | None
    settings: tuple[Setting, ...]


class ProfileRefused(ValueError):
    """A profile name this harness does not know, or a table that breaks a rule a node or client enforces."""


def matched_table(budget_ms: int = MATCHED_BUDGET_MS) -> tuple[Setting, ...]:
    """Every setting `matched-timeouts` changes, derived from the one budget B."""
    renew = budget_ms // 3
    return (
        Setting("kafka", "broker", "broker.session.timeout.ms", budget_ms, "B"),
        Setting(
            "kafka",
            "broker",
            "replica.lag.time.max.ms",
            budget_ms,
            "B: how long a dead follower stays in the ISR, which an acks=all produce waits for",
        ),
        Setting("kafka", "client", "request.timeout.ms", budget_ms, "B"),
        Setting("kafka", "client", "metadata.max.age.ms", MATCHED_METADATA_MAX_AGE_MS, "fixed, 5 s"),
        Setting(
            "kafka",
            "client",
            "delivery.timeout.ms",
            KAFKA_DELIVERY_TIMEOUT_MS,
            "the client default, written out: it must stay above request.timeout.ms",
        ),
        Setting("vtop", "node", "lease_duration_ms", budget_ms, "B"),
        Setting("vtop", "node", "renew_interval_ms", renew, "B / 3 (renew x 3 <= lease)"),
        Setting("vtop", "node", "poll_interval_ms", 1_000, "fixed, 1 s"),
        Setting("vtop", "driver", "request_timeout_ms", budget_ms, "B, as the Kafka client's request.timeout.ms"),
    )


def render(name: str) -> Profile:
    if name == DEFAULTS:
        return Profile(DEFAULTS, None, ())
    if name == MATCHED:
        profile = Profile(MATCHED, MATCHED_BUDGET_MS, matched_table(MATCHED_BUDGET_MS))
        check(profile)
        return profile
    raise ProfileRefused(f"unknown profile {name!r}; this harness knows {', '.join(PROFILES)}")


def _pick(profile: Profile, system: str, target: str) -> dict[str, int]:
    return {s.key: s.value for s in profile.settings if s.system == system and s.target == target}


def vtop_lease(profile: Profile) -> dict[str, int]:
    """The lease keys a profile writes under `data.lease` in each node config; empty for `defaults`."""
    return _pick(profile, "vtop", "node")


def effective_vtop_lease(profile: Profile) -> dict[str, int]:
    """The lease the nodes run with: the profile's keys over the binary's defaults."""
    return {**VTOP_DEFAULT_LEASE, **vtop_lease(profile)}


def kafka_broker_env(profile: Profile) -> dict[str, str]:
    """The broker settings as the apache/kafka image reads them (KAFKA_ + the key, dots as underscores)."""
    return {
        "KAFKA_" + key.upper().replace(".", "_"): str(value) for key, value in _pick(profile, "kafka", "broker").items()
    }


def kafka_client_properties(profile: Profile) -> list[str]:
    """`key=value` lines for the producer's --command-config, after the harness's own; empty for `defaults`."""
    return [f"{key}={value}" for key, value in _pick(profile, "kafka", "client").items()]


def vtop_driver_env(profile: Profile) -> dict[str, str]:
    """Environment for vtop/failover-driver.sh; empty for `defaults` (the driver's own 30 s stands)."""
    return {key.upper(): str(value) for key, value in _pick(profile, "vtop", "driver").items()}


def vtop_node_config(text: str, profile: Profile) -> str:
    """A committed vtop/ha-node-*.yaml with the profile's lease keys added under `data.lease`.

    Text, not a YAML round trip: the harness runs where PyYAML is absent, and the committed file's comments
    stay as they are. Refuses a file whose lease block is not where the committed ones have it, or that sets
    a lease key already (the profile would then not be the only source of the value)."""
    keys = vtop_lease(profile)
    if not keys:
        return text
    lines = text.splitlines(keepends=True)
    anchor = [i for i, line in enumerate(lines) if line.rstrip("\n") == "  lease:"]
    if len(anchor) != 1:
        raise ProfileRefused(f"the node config has {len(anchor)} `  lease:` lines under `data:`, expected one")
    present = [key for key in keys if any(line.strip().startswith(f"{key}:") for line in lines)]
    if present:
        raise ProfileRefused(f"the node config already sets {present}: the profile must be their only source")
    insert = [f"    {key}: {value}\n" for key, value in keys.items()]
    return "".join(lines[: anchor[0] + 1] + insert + lines[anchor[0] + 1 :])


def compose_override(system: str, profile: Profile, node_configs: dict[int, str] | None = None) -> dict | None:
    """A compose file to layer over the committed one (`docker compose -f base -f override`), or None.

    Kafka: the broker settings added to each broker's environment. VTOP: each node's rendered config mounted
    over the committed one (compose merges volumes by their container path). `node_configs` maps node number
    to the host path of its rendered config."""
    if system == "kafka":
        env = kafka_broker_env(profile)
        if not env:
            return None
        return {"services": {f"kafka-{n}": {"environment": dict(env)} for n in (1, 2, 3)}}
    if system == "vtop":
        if not vtop_lease(profile):
            return None
        if not node_configs or sorted(node_configs) != [1, 2, 3]:
            raise ProfileRefused("a VTOP override needs the rendered config of nodes 1, 2 and 3")
        return {
            "services": {f"vtop-{n}": {"volumes": [f"{node_configs[n]}:/etc/vtop/node.yaml:ro"]} for n in (1, 2, 3)}
        }
    raise ProfileRefused(f"unknown system {system!r}")


def params(profile: Profile) -> dict:
    """The profile as environment.json records it (`comparable.profile_params`)."""
    return {"name": profile.name, "budget_ms": profile.budget_ms, "settings": [s._asdict() for s in profile.settings]}


def params_hash(profile: Profile) -> str:
    """Sixteen hex digits over `params`, the `profile_params_hash` column: every row says which table it ran."""
    canonical = json.dumps(params(profile), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()[:16]


def lease_margin_problems(lease_ms: int, renew_ms: int, poll_ms: int) -> list[str]:
    """What is wrong with a lease, by the rules the cluster plane states.

    1. renew x 3 <= lease (`ddia-replication-consensus`: a stall shorter than two renewals must not cost the
       range, or a short lease turns stalls into failovers).
    2. The lease agent's own startup check (`LeaseAgentConfig::validate`): one lost round, from the start of
       the last good one (two renew intervals, the minimum pause, and the retry after the poll interval), must
       fit inside the lease a rival can see (the lease less twice the clock skew metadata tolerates for it).
    """
    problems = []
    if lease_ms <= 0 or lease_ms > VTOP_MAX_LEASE_DURATION_MS:
        problems.append(f"lease_duration_ms {lease_ms} is outside 1..{VTOP_MAX_LEASE_DURATION_MS}")
    if renew_ms * 3 > lease_ms:
        problems.append(f"renew_interval_ms {renew_ms} x 3 = {renew_ms * 3} exceeds lease_duration_ms {lease_ms}")
    skew = min(max(lease_ms // 20, VTOP_MIN_LEASE_SKEW_BOUND_MS), lease_ms // 10)
    one_lost_round = 2 * renew_ms + VTOP_MIN_ROUND_PAUSE_MS + max(poll_ms, VTOP_MIN_ROUND_PAUSE_MS)
    if one_lost_round >= lease_ms - 2 * skew:
        problems.append(
            f"one lost renewal round ({one_lost_round} ms) does not fit in the {lease_ms - 2 * skew} ms "
            f"a rival can see (lease less twice the {skew} ms skew bound): the node would refuse it"
        )
    return problems


def kafka_client_problems(client: dict[str, int]) -> list[str]:
    """The JVM producer refuses a delivery.timeout.ms under linger.ms + request.timeout.ms."""
    delivery = client.get("delivery.timeout.ms", KAFKA_DELIVERY_TIMEOUT_MS)
    floor = client.get("linger.ms", KAFKA_LINGER_MS) + client.get("request.timeout.ms", 30_000)
    if delivery < floor:
        return [f"delivery.timeout.ms {delivery} is under linger.ms + request.timeout.ms ({floor})"]
    return []


def check(profile: Profile) -> None:
    """Refuse a table a node or a client would refuse, or that breaks the lease margin rule."""
    lease = effective_vtop_lease(profile)
    problems = lease_margin_problems(lease["lease_duration_ms"], lease["renew_interval_ms"], lease["poll_interval_ms"])
    problems += kafka_client_problems(_pick(profile, "kafka", "client"))
    if problems:
        raise ProfileRefused(f"profile {profile.name} refused: {'; '.join(problems)}")


def table_rows(profile: Profile) -> list[tuple[str, str, str, str]]:
    """(system, setting, value, derivation) per row, for the report's profile table."""
    where = {
        "broker": "Kafka broker",
        "client": "Kafka client",
        "node": "VTOP node (data.lease)",
        "driver": "VTOP native driver",
    }
    return [(where[s.target], s.key, f"{s.value:,} ms", s.derivation) for s in profile.settings]
