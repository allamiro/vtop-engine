"""What each connection of the engine really was, from two witnesses that must agree (#747).

The first is a capture in the engine's network namespace. `FILTER` keeps the packets that open or close a connection
and those whose payload begins with a TLS handshake record or an HTTP request line, to any port. So the capture holds
the first bytes of a connection when they are one or the other. Anything else is a connection that is not explained,
and the run is refused. The second is the endpoint's own log of every request.

The first ClientHello also says which key shares the engine sent: with an endpoint that takes X25519 only, that tells
the connections that offered the hybrid group from those that did not.
"""
from __future__ import annotations

import json
import struct
from typing import Any, NamedTuple

from region_compare import capture
from region_compare.kind import median, tally
from tls_compare import kind

METHODS = (b"PUT ", b"GET ", b"HEAD", b"POST", b"DELE")
_PAYLOAD = "((tcp[12] & 0xf0) >> 2)"
FILTER = ("tcp and (tcp[tcpflags] & (tcp-syn|tcp-fin|tcp-rst) != 0 or tcp[" + _PAYLOAD + "] = 22 or "
          + " or ".join(f"tcp[{_PAYLOAD}:4] = 0x{word.hex()}" for word in METHODS) + ")")


class Opened(NamedTuple):
    """One connection the engine opened."""

    to: tuple[str, int]
    first: bytes | None  # what it sent first, when that is a handshake or a request
    unused: bool  # closed without having sent anything
    retried: bool  # the endpoint asked for another key share


def opened(data: bytes) -> list[Opened]:
    """Every connection in the capture, in the order of its first SYN."""
    live: dict[tuple[str, int, str, int], dict[str, Any]] = {}
    every = []
    for _when, source, source_port, target, target_port, sequence, _ack, flags, payload in capture.packets(data):
        state = live.get((source, source_port, target, target_port))
        if flags & capture.SYN and not flags & capture.ACK:
            if state is None or state["isn"] != sequence:
                state = {"to": (target, target_port), "isn": sequence, "first": None, "unused": False,
                         "retried": False}
                live[(source, source_port, target, target_port)] = state
                every.append(state)
        elif state is not None and sequence == (state["isn"] + 1) % 2**32:
            if payload:
                state["first"] = state["first"] or payload
            elif flags & (capture.FIN | capture.RST):
                state["unused"] = state["first"] is None
        elif state is None and payload:
            answered = live.get((target, target_port, source, source_port))
            hello = capture.server_hello(payload) if answered else None
            if hello and hello.retry:
                answered["retried"] = True
    return [Opened(**{name: state[name] for name in Opened._fields}) for state in every]


def key_shares(record: bytes) -> list[str] | None:
    """The groups a ClientHello sends a key share for, in its order; None when this is not a whole ClientHello."""
    if len(record) < 9 or record[0] != 22 or record[5] != 1:
        return None
    body = record[9:9 + int.from_bytes(record[6:9], "big")]
    if len(body) != int.from_bytes(record[6:9], "big"):
        return None
    try:
        at = 35 + body[34]
        at += 2 + int.from_bytes(body[at:at + 2], "big")
        at += 1 + body[at]
        end = at + 2 + int.from_bytes(body[at:at + 2], "big")
        at += 2
        while at < end:
            extension, size = struct.unpack("!HH", body[at:at + 4])
            if extension == 51:
                value, shares, inner = body[at + 4:at + 4 + size], [], 2
                while inner < len(value):
                    group, length = struct.unpack("!HH", value[inner:inner + 4])
                    shares.append(capture.GROUPS.get(group, f"0x{group:04x}"))
                    inner += 4 + length
                return shares
            at += 4 + size
    except (IndexError, struct.error):
        return None
    return []


def group_name(said: str) -> str:
    """The endpoint's word for a group, in the capture's spelling. It gives a number for one it has no name for."""
    if said.lower().startswith("0x"):
        try:
            return capture.GROUPS.get(int(said, 16), said)
        except ValueError:
            return said
    known = {name.lower(): name for name in capture.GROUPS.values()}
    return known.get(said.lower(), said)


def signing(said: str) -> str:
    """How a request's body was covered by its signature. A digest is one kind, whatever its value."""
    return "sha256" if len(said) == 64 else said or "none"


class Proof(NamedTuple):
    columns: dict[str, Any]
    faults: list[str]  # why the run does not show that the arm got its protocol; empty when it does


def read(arm: str, wire: dict[str, Any], log: str, endpoint: tuple[str, int]) -> Proof:
    """`wire` is what `Rig.captured` filled, `log` the endpoint's requests as JSON lines."""
    dropped = wire.get("dropped")
    try:
        found = opened(wire["data"])
        connections = capture.connections(wire["data"], endpoint[1])
    except (KeyError, ValueError) as exc:
        return Proof({}, [f"the capture cannot be read: {exc}"])
    if dropped is None or dropped:
        lost = f"lost {dropped} packets" if dropped else "did not say how many packets it lost"
        return Proof({}, [f"the capture {lost}"])
    elsewhere = sorted({f"{host}:{port}" for (host, port), *_rest in found if (host, port) != endpoint})
    if elsewhere:
        return Proof({}, [f"the engine also opened connections to {', '.join(elsewhere)}"])
    faults = []
    protocols, groups, ciphers, shares, sizes, resumed = [], [], [], [], [], 0
    for one, connection in zip(found, connections):
        hello = connection.hello
        if one.unused:
            continue
        if hello and one.first and one.first[0] == 22:
            protocols.append(hello.version)
            groups.append(hello.group or "not said")
            ciphers.append(hello.cipher)
            resumed += hello.resumed
            offered = key_shares(one.first)
            shares.append("not read" if offered is None else "+".join(offered) or "none")
            sizes.append(5 + int.from_bytes(one.first[3:5], "big"))
        elif not hello and one.first and one.first.startswith(METHODS) and b" HTTP/1.1\r\n" in one.first:
            protocols.append(kind.CLEAR)
        else:
            protocols.append("unexplained")
    rtt, size = median(c.rtt_ms for c in connections if c.rtt_ms is not None), median(sizes)
    columns: dict[str, Any] = {
        "protocol": tally(protocols), "key_exchange": tally(groups), "cipher": tally(ciphers),
        "connections": len(found), "connections_unused": sum(one.unused for one in found),
        "handshakes_resumed": resumed, "handshakes_retried": sum(one.retried for one in found),
        "client_key_shares": tally(shares), "client_hello_bytes": "" if size is None else f"{size:.0f}",
        "capture_dropped": dropped, "rtt_ms": "" if rtt is None else f"{rtt:.2f}"}
    if rtt is None:
        faults.append("no round trip could be measured")
    faults += kind.arm_problems(arm, columns)
    more, said = _witness(arm, log, len(protocols))
    return Proof({**columns, **more}, faults + said)


def _witness(arm: str, log: str, in_use: int) -> tuple[dict[str, Any], list[str]]:
    """The endpoint's account of the same run, and where it disagrees."""
    try:
        requests = [json.loads(line) for line in log.splitlines() if line.strip()]
        came = [(one["scheme"], one["tls"], group_name(one["group"]), one["cipher"]) for one in requests]
        carried = {one["connection"] for one in requests}
        reused = any(one["resumed"] == "r" for one in requests)
        # "Not there" is an ordinary answer to a HEAD.
        errors = [f"{one['method']} {one['status']}" for one in requests
                  if not 200 <= int(one["status"]) < 400 and one["status"] != "404"]
        signed = [signing(one["signing"]) for one in requests if one["method"] == "PUT"]
        http = {one["http"] for one in requests}
    except (ValueError, KeyError, TypeError) as exc:
        return {}, [f"the endpoint's log cannot be read: {exc!r}"]
    columns = {"requests": len(requests), "request_errors": tally(errors) or "none", "payload_signing": tally(signed)}
    if not requests:
        return columns, ["the endpoint's log holds no request"]
    group = kind.GROUPS.get(arm)
    wanted = ("https", kind.VERSION, group, kind.CIPHER) if group else ("http", "", "", "")
    faults = [f"the endpoint says that requests came over {' '.join(filter(None, other))}"
              for other in sorted(set(came) - {wanted})]
    if http != {"HTTP/1.1"}:
        faults.append(f"the endpoint says that requests were {', '.join(sorted(http))}, not HTTP/1.1")
    if reused:
        faults.append("the endpoint says that TLS sessions were resumed")
    if len(carried) > in_use:
        faults.append(f"the endpoint had requests on {len(carried)} connections and the capture saw {in_use} in use")
    return columns, faults
