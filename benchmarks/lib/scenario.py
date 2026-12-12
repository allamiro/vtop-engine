"""Scenario loading.

A scenario is a small, flat YAML document. We use PyYAML when available and
otherwise fall back to a minimal parser for the subset the bundled scenarios
use — flat `key: value` lines plus folded/literal block scalars — so the
framework runs with no third-party deps.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any

# Defaults for every tunable knob. Scenario files override a subset.
DEFAULTS: dict[str, Any] = {
    "name": "scenario",
    "description": "",
    "volume": 1000,                 # number of input files
    # small | medium | large | mixed, or a whole number of bytes: every file
    # that size (a line format stops at the first line that reaches it).
    "file_size": "small",
    "format": "jsonl",              # jsonl|csv|txt|cef|leef|syslog|mixed|binary
    "batch_max_records": 10000,
    "batch_max_bytes": 104857600,
    "batch_max_age_seconds": 60,
    "compression": "gzip",          # none | gzip | zstd
    "compression_level": 6,
    "checksum": "sha256",           # sha256 | blake3 | disabled (engine: sha256)
    "backend": "mock",              # mock | mock_fail | mock_limited | minio
    "duration_seconds": 0,          # 0 = drain once; >0 = sustained load for N s
    # How much work to add per cycle, as a multiple of the ORIGINAL volume.
    # The default re-seeds a quarter of it, which the engine drains within the
    # cycle — load, but never a deficit. Above ~1.0 the seeder outruns the
    # engine and a real backlog accumulates, which is the only condition the
    # sustained-backpressure hypotheses (#98) are about. See
    # scenarios/11-backpressure-soak.yaml.
    "backlog_multiplier": 0.25,
    # Seed WHILE the engine works, instead of between cycles.
    #
    # The serial loop cannot produce a backlog at any volume or multiplier:
    # `process-once` drains everything it can see before returning (for a
    # file source, up to 4,096 files with new data per run, #736), and only
    # then is more work added, so the engine is caught up by construction at
    # the end of every cycle. That is why the original 1M rec/s framing of #98
    # would not have measured what it wanted either — the deficit came from
    # Kafka producing continuously, which is a property of the SOURCE, not of
    # the volume. A background seeder restores that property at any scale.
    "seed_concurrently": False,
    # Seconds between background seeding rounds, when seeding concurrently.
    "seed_interval_seconds": 1.0,
    "fault": "none",                # none | verify_fail | replay
    # Assert the outcome instead of only recording it (#663): with true, a run
    # in which any batch failed, nothing committed, or (for whole-file input)
    # fewer objects committed than files were seeded exits 6 after writing its
    # summary. Off by default: most scenarios measure failure as a result.
    "require_all_committed": False,
    "sys_sample_interval": 1.0,     # seconds between system-metric samples
    "bucket": "telemetry-data",
    "endpoint_url": "",             # for backend=minio
    # "" = derive from the backend (true only for the lab minio backend, false
    # for everything else — see lib/engine.py). Provisioning a bucket against
    # a real endpoint is a scenario's explicit opt-in, never an inference.
    "create_bucket": "",
    # Where the SENDER runs (#476): "host" launches target/release/vtopctl
    # as a host process, today's behaviour; "container" execs the same
    # mounted binary inside the compose stack's vtop-engine service (profile
    # `containerized`), where a middlebox can later sit in its L3 path.
    # Host stays the default: it is the cheaper way to run every unshaped
    # scenario, and rewriting the bundled scenarios would make their
    # historical numbers incomparable to their future ones.
    "runner_mode": "host",
    # WHICH ENGINE runs the window (#510), see lib/engine_run.py.
    # "process-once" is a fresh `vtopctl process-once` per cycle — today's
    # behaviour, and the default so every recorded scenario keeps the engine it
    # was measured on. "run" is ONE long-lived `vtopctl run` for
    # duration_seconds, with its own /metrics scraped into engine_metrics.csv:
    # the only mode in which anything that lives in the engine process — a rate
    # cap's token bucket, the width controller, a process-lifetime counter —
    # survives long enough to be observed.
    "engine_mode": "process-once",
    # engine_mode: run only. At most 1.0: the series promises per-second buckets.
    "engine_scrape_interval_seconds": 1.0,
    # The lab's HTTP/3-terminating proxy hop (#484). False = the engine dials
    # the store directly, as every other scenario does. True DECLARES that this
    # run goes through the `h3` profile's proxy, which is what lets the harness
    # treat its loopback port as the lab store — credentials, endpoint
    # translation, the CA the handshake needs — and refuse a run that claimed
    # the hop and went around it. A declaration rather than an inference from
    # the port, for the reason lib/engine.py spells out: loopback 9443 is an
    # entirely ordinary address for somebody else's TLS service.
    "h3_proxy": False,
    # Bandwidth shaping between the engine and the store (#403), see
    # lib/shaping.py. "" = unshaped; the rest matter only when it is set.
    "shaping_api_url": "",
    "shaping_proxy": "minio",
    "shaping_bandwidth_kbps": 0,      # KILOBYTES/s — toxiproxy's own unit
    "shaping_latency_ms": 0,
    "shaping_jitter_ms": 0,
    # WHICH shaper (#477): "toxiproxy" is the TCP-terminating proxy above and
    # stays the default, so every recorded scenario keeps the link it was
    # measured on. "netem" is the L3 middlebox in lib/netem.py — the one that
    # can drop packets, police a rate and share a queue. Naming it IS the
    # opt-in: a netem scenario has no api_url to switch on.
    "shaping_driver": "toxiproxy",
    # netem only. Loss lands on the DATA direction; the model names how it
    # arrives, not how much. The rate keys are KILOBITS/s, tc's unit — not the
    # kilobytes shaping_bandwidth_kbps above takes.
    "shaping_loss_pct": 0,
    "shaping_loss_model": "random",   # random | gemodel (bursty)
    "shaping_bottleneck_kbps": 0,
    "shaping_buffer_bdp": 0,          # bottleneck buffer, in BDP multiples
    "shaping_policer_kbps": 0,        # a policer holds no queue
    # THE FLOW BESIDE THE UPLOAD (#478), see lib/competitor.py. A plain-TCP
    # bulk flow across the same netem bottleneck, measured alone, then beside
    # VTOP, then alone again — because the number that authorises a
    # concurrency knob is what the NEIGHBOUR got, not what VTOP got. Absent —
    # the default — means no competitor and blank competitor columns;
    # `<mode>:<seconds>`, e.g. `bulk:60`, means one. Flat and a single string, because the
    # dependency-free fallback parser is flat by design. netem only: a
    # per-connection toxic gives two flows no shared queue, and lib/shaping.py
    # refuses the combination by name.
    "shaping_competitor": "",
    # THE OPERATOR EGRESS CEILING (#481): `upload.max_egress_bytes_per_second`,
    # written through to the engine's config. "" = unset, which is the engine's
    # own default and today's pipeline. Present — zero and sub-minimum values
    # included — it is written as given, so the engine refuses what an
    # operator's config would be refused for, and a backend that cannot shape
    # its bytes refuses it at startup instead of running uncapped under a
    # capped name. Measured against the engine's own
    # vtop_upload_egress_bytes_total, which only `engine_mode: run` can scrape
    # (benchmarks/egress_cap_check.py reads it).
    "upload_max_egress_bytes_per_second": "",
}


def reseed_count(volume: int, multiplier: float) -> int:
    """How many files to add per sustained-load cycle.

    Extracted from the runner so the arithmetic that decides whether a soak
    builds a backlog can be tested without running one. Always at least one
    file: a multiplier rounding to zero would silently turn a sustained-load
    scenario into a single-cycle drain, which looks like a passing run of
    something it never did (#98).
    """
    # ROUNDED, not truncated. `int()` floors, and a multiplier whose binary
    # representation lands a hair under the integer (1.15, 0.29) then seeds one
    # file fewer every round — permanently understating both bytes_seeded and
    # the very deficit this knob exists to create (review).
    return max(1, round(volume * multiplier))


def initial_seed(scenario) -> int:
    """The scenario's `initial_seed`: the RNG seed for the dataset generated
    before the engine starts, or 0 for OS entropy (every scenario's behaviour
    before the key existed, and still the default).

    The concurrent seeder's rounds were already reproducible (seed 10000 +
    round number); the up-front volume was not. For a scenario whose up-front
    volume is two files, that draw alone decides whether the first seconds of
    the window can feed the thing under test (#481, review), so a scenario may
    pin it. Refused unless it is a non-negative integer: a typo must not fall
    back to entropy and run a different workload under the same name.
    """
    raw = scenario.get("initial_seed", 0)
    if raw in (None, ""):
        return 0
    if isinstance(raw, bool):
        raise ValueError(f"initial_seed must be a non-negative integer, got {raw!r}")
    try:
        value = int(str(raw).strip())
    except ValueError:
        raise ValueError(f"initial_seed must be a non-negative integer, got {raw!r}") from None
    if value < 0:
        raise ValueError(f"initial_seed must be a non-negative integer, got {raw!r}")
    return value


@dataclass
class Scenario:
    values: dict[str, Any] = field(default_factory=dict)

    def __getattr__(self, key: str) -> Any:
        try:
            return self.values[key]
        except KeyError as exc:  # pragma: no cover - defensive
            raise AttributeError(key) from exc

    def get(self, key: str, default: Any = None) -> Any:
        return self.values.get(key, default)


def _split_flow_items(s: str) -> list[str]:
    """Split a flow-sequence body on its TOP-LEVEL commas, honouring quotes so
    a comma inside ``"a,b"`` does not split the item. Kept minimal (no nested
    collections): the only flow collections the scenarios use are flat lists of
    env-var names."""
    items: list[str] = []
    buf: list[str] = []
    quote = ""
    escaped = False
    skip = False  # the paired char of a doubled '' escape, already consumed
    for idx, ch in enumerate(s):
        if skip:
            buf.append(ch)
            skip = False
            continue
        if quote == '"':
            buf.append(ch)
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = ""
        elif quote == "'":
            buf.append(ch)
            if ch == "'":
                # A doubled '' is an escaped literal quote inside a YAML
                # single-quoted scalar and stays in the region; a lone ' closes
                # it. Without this a comma after the '' would wrongly split.
                if idx + 1 < len(s) and s[idx + 1] == "'":
                    skip = True
                else:
                    quote = ""
        elif ch in ("'", '"') and not "".join(buf).strip():
            # A quote opens a quoted item only as the item's first
            # non-whitespace character (review): an apostrophe inside a plain
            # item like ``John's`` is literal and must not swallow the comma
            # and the items after it.
            quote = ch
            buf.append(ch)
        elif ch == ",":
            items.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail or items:
        items.append(tail)
    return [it for it in items if it != ""]


def _coerce(value: str) -> Any:
    v = value.strip()
    # Flow-style sequence: "[a, b, c]" -> a list, matching PyYAML so the
    # fallback loader agrees with it. A command_env_allowlist written inline
    # would otherwise arrive as the whole bracketed string and split into
    # "[AWS_..." / "...]" names the engine cannot resolve (review).
    if len(v) >= 2 and v[0] == "[" and v[-1] == "]":
        return [_coerce(item) for item in _split_flow_items(v[1:-1])]
    # Flow-style MAPPING: "{a: 1}". PyYAML reads it; this parser does not, and
    # the difference used to be silent — the value stayed a string, and
    # write_engine_config then called .items() on it and died with an
    # AttributeError that named neither the key nor the reason (review). The
    # subset this parser handles is a deliberate choice, so the boundary is
    # stated rather than crashed into: a scenario is either readable by both
    # loaders or refused by name.
    if len(v) >= 2 and v[0] == "{" and v[-1] == "}":
        raise ValueError(
            f"flow-style mapping {v!r} is not supported by the dependency-free scenario "
            "parser, and reading it as a string would fail later with no mention of this "
            "line. Write it as an indented block:\n"
            "    transports:\n      tcp_tls:\n        max_concurrency: 4\n"
            "— which both loaders read identically — or install PyYAML")
    if v.startswith('"') and v.endswith('"'):
        return v[1:-1]
    if v.startswith("'") and v.endswith("'"):
        # YAML single-quoted scalars escape a literal quote by doubling it.
        return v[1:-1].replace("''", "'")
    low = v.lower()
    if low in ("true", "false"):
        return low == "true"
    try:
        return int(v)
    except ValueError:
        pass
    try:
        return float(v)
    except ValueError:
        pass
    return v


# The two YAML block-scalar styles, each bare or with a chomping indicator.
# The bundled scenarios write their descriptions as `>-` blocks, and the old
# line-at-a-time parser stored the literal ">-" and dropped the prose — while
# the module promised it could read every bundled scenario.
_BLOCK_INDICATORS = (">", ">-", ">+", "|", "|-", "|+")


def _strip_inline_comment(s: str) -> str:
    """Drop a YAML inline comment: a ``#`` at the start of the value or one
    preceded by whitespace begins a comment; a ``#`` inside a token (a URL
    fragment, an issue reference like ``#98``) is literal — and a ``#`` inside a
    quoted value (``"foo # bar"``) is content, so quote state is tracked before
    a comment can start."""
    prev_ws = True  # the start of the value counts as preceded by whitespace
    quote = ""
    escaped = False
    skip = False     # the paired char of a doubled '' escape, already consumed
    started = False  # a non-whitespace char has been seen
    for idx, ch in enumerate(s):
        if skip:
            skip = False
        elif quote == '"':
            # Double quotes honour backslash escaping in YAML.
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                quote = ""
        elif quote == "'":
            # A doubled '' is an escaped literal quote and stays in the region;
            # a lone ' closes it — so a '#' after the '' is still content.
            if ch == "'":
                if idx + 1 < len(s) and s[idx + 1] == "'":
                    skip = True
                else:
                    quote = ""
        elif ch in ("'", '"') and not started:
            # A quote opens a quoted scalar only as the value's FIRST
            # non-whitespace character (review): an apostrophe inside a plain
            # scalar like ``John's # note`` is literal, not a quote delimiter,
            # so a following comment must still be stripped.
            quote = ch
        elif ch == "#" and prev_ws:
            return s[:idx]
        if ch not in " \t":
            started = True
        prev_ws = ch in " \t"
    return s


def _fallback_parse(text: str) -> dict[str, Any]:
    out: dict[str, Any] = {}
    lines = text.splitlines()
    i = 0
    while i < len(lines):
        raw = lines[i]
        i += 1
        # Block-scalar detection looks at the RAW post-colon value, before any
        # comment stripping, and the block body is consumed verbatim: the "#98"
        # and "#102" in the descriptions are citations inside prose, and a
        # comment strip would truncate every line at the first one.
        if ":" in raw and not raw.lstrip().startswith("#"):
            key_part, _, val_part = raw.partition(":")
            indicator = val_part.strip()
            if indicator in _BLOCK_INDICATORS:
                key_indent = len(raw) - len(raw.lstrip())
                block: list[str] = []
                while i < len(lines):
                    nxt = lines[i]
                    if nxt.strip() and len(nxt) - len(nxt.lstrip()) <= key_indent:
                        break
                    block.append(nxt)
                    i += 1
                # A deliberate approximation of YAML folding, kept only as
                # large as the bundled scenarios need: folded (>) joins lines
                # with spaces, literal (|) with newlines, interior blank
                # lines are dropped rather than becoming paragraph breaks,
                # and every chomping variant (bare, -, +) is treated as
                # strip — trailing newlines never survive.
                joiner = " " if indicator.startswith(">") else "\n"
                out[key_part.strip()] = joiner.join(
                    ln.strip() for ln in block if ln.strip())
                # `i` already rests on the terminating line, so flat parsing
                # resumes there and keys after the block still parse.
                continue
            # A block SEQUENCE: "key:" with no inline value (a trailing comment
            # like "key: # note" still counts as empty), followed by
            # more-indented "- item" lines (review). Without this the fallback
            # parser recorded the key as "" and dropped every item, so a
            # command_env_allowlist written as a YAML list silently vanished
            # when PyYAML was absent — and an env-authenticated command backend
            # then lost the credentials CommandPolicy restores from that field.
            if _strip_inline_comment(val_part).strip() == "":
                key_indent = len(raw) - len(raw.lstrip())
                seq: list[Any] = []
                j = i
                while j < len(lines):
                    nxt = lines[j]
                    stripped = nxt.lstrip()
                    if not nxt.strip() or stripped.startswith("#"):
                        # A blank line OR a comment-only line inside the
                        # sequence is skipped, not a terminator: YAML allows
                        # both between items.
                        j += 1
                        continue
                    nxt_indent = len(nxt) - len(nxt.lstrip())
                    if nxt_indent > key_indent and stripped.startswith("- "):
                        item = _strip_inline_comment(stripped[2:]).strip()
                        seq.append(_coerce(item) if item else "")
                        j += 1
                    else:
                        break
                if seq:
                    out[key_part.strip()] = seq
                    i = j
                    continue
                # Not a sequence: more-indented "key: value" children form a
                # NESTED MAP (e.g. upload.transports.<name>.<knob>, #480). Collect
                # the child block and recurse on it dedented, so nested maps
                # survive when PyYAML is absent instead of being dropped to "".
                child_end = i
                while child_end < len(lines):
                    nxt = lines[child_end]
                    if not nxt.strip() or nxt.lstrip().startswith("#"):
                        child_end += 1
                        continue
                    if (len(nxt) - len(nxt.lstrip())) <= key_indent:
                        break
                    child_end += 1
                child_block = lines[i:child_end]
                non_blank = [
                    cl for cl in child_block
                    if cl.strip() and not cl.lstrip().startswith("#")
                ]
                if non_blank:
                    base = min(len(cl) - len(cl.lstrip()) for cl in non_blank)
                    dedented = "\n".join(cl[base:] for cl in child_block)
                    nested = _fallback_parse(dedented)
                    if nested:
                        out[key_part.strip()] = nested
                        i = child_end
                        continue
        line = raw.split("#", 1)[0].rstrip()
        if not line.strip():
            continue
        if ":" not in line:
            continue
        key, _, val = line.partition(":")
        out[key.strip()] = _coerce(val) if val.strip() else ""
    return out


def load_scenario(path: str) -> Scenario:
    with open(path, encoding="utf-8") as fh:
        text = fh.read()
    parsed: dict[str, Any]
    try:
        import yaml  # type: ignore
    except ImportError:
        # PyYAML not installed — use the minimal flat-subset parser.
        parsed = _fallback_parse(text)
    else:
        # PyYAML is available: a real syntax error should surface, not be
        # silently mis-read by the fallback parser.
        parsed = yaml.safe_load(text) or {}

    values = dict(DEFAULTS)
    values.update({k: v for k, v in parsed.items() if v is not None})
    # Derive the name from the FILE, not from `values`: DEFAULTS already carries
    # name="scenario", so checking values here was always truthy and this branch
    # was dead. Every unnamed scenario was therefore called "scenario", which
    # collides in run ids and makes matrix results indistinguishable.
    if not parsed.get("name"):
        values["name"] = os.path.splitext(os.path.basename(path))[0]
    return Scenario(values)
