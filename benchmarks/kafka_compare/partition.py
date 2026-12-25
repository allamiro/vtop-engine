"""Cutting a node off by dropping its packets, instead of taking its network away (#597 F3).

`docker network disconnect` removes the container's interface and its name from the network's DNS: peers and
clients learn at once that the node is gone ("no such host", "network unreachable"). A real partition says nothing.
Here every packet to and from the node is dropped inside its own network namespace, so its interface, address and
name stay and the other side waits out its own timeouts.

The containers have no capabilities (`cap_drop: ALL`, the same for both systems), so the rules are written from the
host: `sudo -n nsenter --target <pid> --net iptables`. Loopback is left alone, so the node still talks to itself.
A cut that dropped nothing in either direction is not a partition, and `heal` says so.
"""
from __future__ import annotations

import platform
import subprocess
from collections.abc import Callable

IPTABLES = "iptables"
NETWORK_DISCONNECT = "network-disconnect"
METHODS = (IPTABLES, NETWORK_DISCONNECT)
TAG = "vtop-failover-cut"
CHAINS = (("INPUT", "-i"), ("OUTPUT", "-o"))
OTHER = f"or pass --partition-method {NETWORK_DISCONNECT}, which the report then names"

TEXT = {
    IPTABLES: "every packet to and from the node dropped by iptables in its own network namespace (its address and "
              "name stay)",
    NETWORK_DISCONNECT: "`docker network disconnect`, which also removes the node's name from the network's DNS",
}


class NotCut(RuntimeError):
    """The node was not cut off as asked, so what followed is not a partition's result."""


def _inside(pid: int, script: str) -> list[str]:
    return ["sudo", "-n", "nsenter", "--target", str(pid), "--net", "sh", "-c", script]


def _rule(chain: str, flag: str) -> str:
    return f"{chain} ! {flag} lo -m comment --comment {TAG} -j DROP"


# First in every script. A pid is only a number: if the container died and the host gave it to a process of its own,
# these rules would cut the host off the network, its SSH and its instance metadata with it. So the namespace entered
# must not be the host's. The rules are IPv4's: the lab's networks have no IPv6, and an address there is refused.
GUARD = ("[ \"$(readlink /proc/self/ns/net)\" != \"$(readlink /proc/1/ns/net)\" ] || "
         "{ echo \"refused: this is the host's own network namespace\" >&2; exit 97; }; "
         "[ -n \"$(readlink /proc/1/ns/net)\" ] || "
         "{ echo 'refused: the namespaces cannot be compared' >&2; exit 97; }; ")
NO_IPV6 = ("if grep -qsv ' lo$' /proc/self/net/if_inet6; then "
           "echo 'refused: the container has an IPv6 address, which these rules do not cut' >&2; exit 98; fi; ")


def cut_script() -> str:
    return GUARD + NO_IPV6 + " && ".join(f"iptables -w 5 -A {_rule(chain, flag)}" for chain, flag in CHAINS)


def heal_script() -> str:
    """Prints both chains' counters, then removes the rules."""
    counters = " && ".join(f"iptables -w 5 -nvxL {chain}" for chain, _ in CHAINS)
    return GUARD + counters + " && " + " && ".join(f"iptables -w 5 -D {_rule(chain, flag)}" for chain, flag in CHAINS)


def dropped(listing: str) -> dict[str, int]:
    """Packets dropped by each of our rules, from `iptables -nvxL` of both chains."""
    out: dict[str, int] = {}
    chain = ""
    for line in listing.splitlines():
        words = line.split()
        if line.startswith("Chain ") and len(words) > 1:
            chain = words[1]
        elif TAG in line and words and words[0].isdigit():
            out[chain] = int(words[0])
    return out


def container_pid(sh: Callable, name: str) -> int:
    text = sh(["docker", "inspect", "--format", "{{.State.Pid}}", name]).stdout.strip()
    if not text.isdigit() or int(text) < 1:
        raise NotCut(f"{name} has no running process to cut off (pid {text!r})")
    return int(text)


def cut(sh: Callable, pid: int) -> None:
    sh(_inside(pid, cut_script()), timeout=30)


def heal(sh: Callable, pid: int) -> dict[str, int]:
    """Remove the rules; the packets each dropped. NotCut when either direction dropped none."""
    counts = dropped(sh(_inside(pid, heal_script()), timeout=30).stdout)
    idle = [chain for chain, _ in CHAINS if not counts.get(chain)]
    if idle:
        raise NotCut(f"fault not reached: the {' and '.join(idle)} rule dropped no packet while the node was cut off "
                     f"({counts})")
    return counts


def preflight(sh: Callable, image: str, network: str = "bridge") -> None:
    """Cut a throwaway container off and heal it, before a run that may only reach its first partition hours in.
    Raises SystemExit naming the flag for a host that cannot."""
    if platform.system() != "Linux":
        raise SystemExit("failover run refused: --partition-method iptables needs a Linux host whose container "
                         f"processes it can enter, and this is {platform.system()}. Run on Linux, {OTHER}.")
    name = "kc-fo-partition-check"
    # An idle container sends nothing, so only the inbound rule is judged here (the host pings it); a real node's
    # peers and clients exercise both, which `heal` checks.
    try:
        sh(["docker", "rm", "-f", name], check=False)
        sh(["docker", "run", "-d", "--name", name, "--network", network, image, "sleep", "120"], timeout=120)
        pid = container_pid(sh, name)
        address = sh(["docker", "inspect", "--format", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}",
                      name]).stdout.strip()
        cut(sh, pid)
        sh(["ping", "-c", "1", "-W", "1", address], check=False, timeout=10)
        listing = sh(_inside(pid, heal_script()), timeout=30).stdout
        if not dropped(listing).get("INPUT"):
            raise NotCut(f"the rule dropped nothing when the host pinged {address}")
    except (RuntimeError, OSError, subprocess.SubprocessError) as exc:
        raise SystemExit(f"failover run refused: a test container could not be cut off with iptables: {exc}. The run "
                         "needs passwordless sudo, nsenter and iptables on this host. Fix that, "
                         f"{OTHER}.") from exc
    finally:
        sh(["docker", "rm", "-f", name], check=False)
