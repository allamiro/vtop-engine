"""What the engine really negotiated, read from its own packets (#747).

A TLS 1.3 handshake starts in clear text: the ServerHello names the version, the cipher suite and the key-exchange
group that the connection uses. So a capture in the engine's network namespace shows them for every connection the
engine opened, without a change to the engine and without asking the server.

The capture holds only the packets that open or close a connection and those whose payload starts like a TLS
handshake record (`FILTER`), so it stays small beside a gigabyte of data. What it cannot read it says: a connection
whose ServerHello was not captured whole is `unread`, never guessed, and a TLS 1.2 connection has no group here (the
group is in a later message), nor can a resumed one be told from a new one: it counts as not resumed.

A capture that lost packets, ends inside one, or read no handshake says nothing about the connections it did see:
every handshake column is then `not measured`, and `Reading.fault` says why (`columns`).
"""
from __future__ import annotations

import struct
from collections.abc import Iterator
from typing import Any, NamedTuple

VERSIONS = {0x0303: "TLSv1.2", 0x0304: "TLSv1.3"}
GROUPS = {0x11EC: "X25519MLKEM768", 0x11EB: "SecP256r1MLKEM768", 0x11ED: "SecP384r1MLKEM1024", 0x001D: "x25519",
          0x0017: "secp256r1", 0x0018: "secp384r1", 0x0019: "secp521r1"}
CIPHERS = {0x1301: "TLS_AES_128_GCM_SHA256", 0x1302: "TLS_AES_256_GCM_SHA384", 0x1303: "TLS_CHACHA20_POLY1305_SHA256",
           0xC02B: "ECDHE-ECDSA-AES128-GCM-SHA256", 0xC02C: "ECDHE-ECDSA-AES256-GCM-SHA384",
           0xC02F: "ECDHE-RSA-AES128-GCM-SHA256", 0xC030: "ECDHE-RSA-AES256-GCM-SHA384"}
# RFC 8446, 4.1.3: a ServerHello with this random is a HelloRetryRequest, and the real one follows it.
RETRY = bytes.fromhex("cf21ad74e59a6111be1d8c021e65b891c2a211167abb8c5e079e09e2c8a8339c")
FIN, SYN, RST, ACK = 1, 2, 4, 16
# A ServerHello, after a possible retry, begins well inside the first 16 KiB a server sends.
HANDSHAKE_BYTES = 16384


def packet_filter(port: int) -> str:
    """tcpdump's expression: connection set-up and end, and payloads that begin with a handshake record (22)."""
    return (f"tcp port {port} and (tcp[tcpflags] & (tcp-syn|tcp-fin|tcp-rst) != 0 "
            "or tcp[((tcp[12] & 0xf0) >> 2)] = 22)")


class Hello(NamedTuple):
    version: str
    cipher: str
    group: str | None
    resumed: bool
    retry: bool


class Connection(NamedTuple):
    rtt_ms: float | None  # SYN to SYN-ACK; None when the SYN was sent twice, since which one was answered is unknown
    first_reply_ms: float | None  # ClientHello to ServerHello
    hello: Hello | None


def packets(data: bytes) -> Iterator[tuple[float, str, int, str, int, int, int, int, bytes]]:
    """(time, source, port, destination, port, sequence, acknowledged, flags, payload) of each IPv4 TCP packet."""
    if len(data) < 24:
        raise ValueError("not a capture: shorter than its header")
    magic = data[:4]
    order = "<" if magic in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1") else ">"
    if magic not in (b"\xd4\xc3\xb2\xa1", b"\x4d\x3c\xb2\xa1", b"\xa1\xb2\xc3\xd4", b"\xa1\xb2\x3c\x4d"):
        raise ValueError("not a capture: no pcap header")
    fraction = 1e9 if magic in (b"\x4d\x3c\xb2\xa1", b"\xa1\xb2\x3c\x4d") else 1e6
    if struct.unpack(order + "I", data[20:24])[0] != 1:
        raise ValueError("the capture is not of an Ethernet interface")
    at = 24
    while at < len(data):
        if at + 16 > len(data):
            raise ValueError("the capture ends inside a packet")
        seconds, part, kept, _length = struct.unpack(order + "IIII", data[at:at + 16])
        frame = data[at + 16:at + 16 + kept]
        if len(frame) != kept:
            raise ValueError("the capture ends inside a packet")
        at += 16 + kept
        if len(frame) < 54 or frame[12:14] != b"\x08\x00" or frame[23] != 6:
            continue
        ip = frame[14:]
        header = (ip[0] & 15) * 4
        tcp = ip[header:struct.unpack("!H", ip[2:4])[0]]
        if len(tcp) < 20:
            continue
        source, target, sequence, acknowledged = struct.unpack("!HHII", tcp[:12])
        yield (seconds + part / fraction, ".".join(map(str, ip[12:16])), source, ".".join(map(str, ip[16:20])), target,
               sequence, acknowledged, tcp[13], tcp[(tcp[12] >> 4) * 4:])


def server_hello(record: bytes) -> Hello | None:
    """The ServerHello at the start of these bytes, or None when they are something else or not all of it."""
    if len(record) < 9 or record[0] != 22 or record[5] != 2:
        return None
    body = record[9:9 + int.from_bytes(record[6:9], "big")]
    try:
        if len(body) != int.from_bytes(record[6:9], "big"):
            return None
        version, retry = int.from_bytes(body[:2], "big"), body[2:34] == RETRY
        at = 35 + body[34]
        cipher = int.from_bytes(body[at:at + 2], "big")
        at += 3
        end = at + 2 + int.from_bytes(body[at:at + 2], "big")
        at, group, resumed = at + 2, None, False
        while at < end:
            kind, size = struct.unpack("!HH", body[at:at + 4])
            value = body[at + 4:at + 4 + size]
            if kind == 43:
                version = int.from_bytes(value, "big")
            elif kind == 51:
                group = int.from_bytes(value[:2], "big")
            elif kind == 41:
                resumed = True
            at += 4 + size
    except (IndexError, struct.error):
        return None
    return Hello(VERSIONS.get(version, f"0x{version:04x}"), CIPHERS.get(cipher, f"0x{cipher:04x}"),
                 None if group is None else GROUPS.get(group, f"0x{group:04x}"), resumed, retry)


def _hello(segments: dict[int, tuple[float, bytes]]) -> tuple[float, Hello] | None:
    """The last ServerHello in a server's first bytes that is not a retry, and when it arrived."""
    found = None
    for start, (when, payload) in sorted(segments.items()):
        whole, end = payload, start + len(payload)
        while end in segments:  # the message goes on in the next segment
            whole += segments[end][1]
            end += len(segments[end][1])
        hello = server_hello(whole)
        if hello and not hello.retry:
            found = (when, hello)
    return found


def connections(data: bytes, port: int) -> list[Connection]:
    """Every connection the client side opened to `port`, in the order of its first SYN."""
    opened: dict[tuple[str, int, str, int], dict[str, Any]] = {}
    every = []
    for when, source, source_port, target, target_port, sequence, acknowledged, flags, payload in packets(data):
        if target_port == port:
            key = (source, source_port, target, target_port)
            if flags & SYN:
                state = opened.get(key)
                if state and state["isn"] == sequence:
                    state["syns"].append(when)
                else:  # a new connection, on a port used before or not
                    opened[key] = {"isn": sequence, "syns": [when], "server": None, "sent": None, "segments": {}}
                    every.append(opened[key])
            elif payload and key in opened and opened[key]["sent"] is None:
                opened[key]["sent"] = when
        elif source_port == port:
            state = opened.get((target, target_port, source, source_port))
            if state is None:
                continue
            if flags & SYN and acknowledged == (state["isn"] + 1) % 2**32:
                state["server"] = state["server"] or (sequence, when)
            elif payload and state["server"]:
                offset = (sequence - state["server"][0] - 1) % 2**32
                if offset < HANDSHAKE_BYTES:
                    state["segments"].setdefault(offset, (when, payload))
    out = []
    for state in every:
        found = _hello(state["segments"])
        rtt = (state["server"][1] - state["syns"][0]) * 1000 if state["server"] and len(state["syns"]) == 1 else None
        reply = (found[0] - state["sent"]) * 1000 if found and state["sent"] is not None else None
        out.append(Connection(rtt, reply, found[1] if found else None))
    return out


class Reading(NamedTuple):
    columns: dict[str, Any]
    fault: str  # why the handshakes were not measured; empty when they were


# What is `not measured` when the capture cannot be trusted.
COLUMNS = ("tls_version", "tls_group", "tls_cipher", "rtt_engine_ms", "tls_first_reply_ms", "connections", "handshakes",
           "handshakes_resumed", "handshakes_unread", "handshakes_per_batch")


def columns(data: bytes, port: int, dropped: int | None, batches: int) -> Reading:
    """The row's TLS columns, for the `batches` that were committed while this was captured. `dropped` is None when
    the capture did not say what it lost."""
    from region_compare.kind import NOT_MEASURED, median, tally

    fault, found = "", []
    try:
        found = connections(data, port)
    except ValueError as exc:
        fault = str(exc)
    hellos = [connection.hello for connection in found if connection.hello]
    if dropped is None:
        fault = fault or "the capture did not say how many packets it lost"
    elif dropped:
        fault = fault or f"the capture lost {dropped} packets"
    if not fault and not hellos:
        fault = f"the capture read no handshake ({len(found)} connections seen)"
    lost = {"capture_dropped": NOT_MEASURED if dropped is None else dropped}
    if fault:
        return Reading({**dict.fromkeys(COLUMNS, NOT_MEASURED), **lost}, f"the handshakes were not measured: {fault}")
    rtt = median(c.rtt_ms for c in found if c.rtt_ms is not None)
    reply = median(c.first_reply_ms for c in found if c.first_reply_ms is not None)
    # Opened, and no ServerHello read: refused, given up, or cut off. In the tallies too, or they would look whole.
    unread = ["unread"] * (len(found) - len(hellos))
    return Reading({
        "tls_version": tally([h.version for h in hellos] + unread),
        "tls_group": tally([h.group or NOT_MEASURED for h in hellos] + unread),
        "tls_cipher": tally([h.cipher for h in hellos] + unread),
        "rtt_engine_ms": NOT_MEASURED if rtt is None else f"{rtt:.2f}",
        "tls_first_reply_ms": NOT_MEASURED if reply is None else f"{reply:.2f}",
        "connections": len(found), "handshakes": len(hellos),
        "handshakes_resumed": sum(h.resumed for h in hellos), "handshakes_unread": len(unread),
        "handshakes_per_batch": f"{len(hellos) / batches:.4f}" if batches else NOT_MEASURED, **lost}, "")
