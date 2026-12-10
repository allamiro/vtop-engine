#!/usr/bin/env python3
"""Fail when a rendered Helm chart runs a container as root, writable or with capabilities.

The chart's values (`podSecurityContext`, `containerSecurityContext` in
helm/vtop/values.yaml) say the pod runs as a non-root user, on a read-only
root filesystem, with every Linux capability dropped and no privilege
escalation. Values are only intent: a template that stops including them, a
new container added without them, or a values file that overrides them, would
still render and install. This reads what `helm template` produced and fails
when any workload breaks one of these rules:

  - the pod, or the container, sets `runAsNonRoot: true`, and no container
    turns it off with `runAsNonRoot: false`;
  - no `runAsUser: 0`, on the pod or on a container;
  - every container (init and ephemeral ones too) sets
    `readOnlyRootFilesystem: true` and `allowPrivilegeEscalation: false`,
    drops `ALL` capabilities, adds none, and is not `privileged`;
  - the render holds at least one workload, so an empty or mis-split render
    cannot pass by checking nothing.

Usage:
  scripts/check-chart-security.py RENDERED.yaml [RENDERED.yaml ...]

Needs PyYAML (scripts/compat/requirements.txt pins it). Exit status: 0 every
workload holds, 1 a rule is broken, 2 a file cannot be read or parsed.
"""

from __future__ import annotations

import sys

import yaml

# Kinds whose pod template the check reads, and where that template is.
POD_PATHS = {
    "Pod": ("spec",),
    "StatefulSet": ("spec", "template", "spec"),
    "Deployment": ("spec", "template", "spec"),
    "DaemonSet": ("spec", "template", "spec"),
    "ReplicaSet": ("spec", "template", "spec"),
    "ReplicationController": ("spec", "template", "spec"),
    "Job": ("spec", "template", "spec"),
    "CronJob": ("spec", "jobTemplate", "spec", "template", "spec"),
}
CONTAINER_LISTS = ("initContainers", "containers", "ephemeralContainers")


def _get(obj, path):
    for key in path:
        if not isinstance(obj, dict):
            return None
        obj = obj.get(key)
    return obj


def check_pod(where: str, pod: dict) -> list[str]:
    """The rules `pod` (a pod spec) breaks, each naming the workload and container."""
    problems: list[str] = []
    pod_ctx = pod.get("securityContext") or {}
    pod_non_root = pod_ctx.get("runAsNonRoot") is True
    if pod_ctx.get("runAsUser") == 0:
        problems.append(f"{where}: the pod sets runAsUser: 0")

    containers = [
        (list_name, c)
        for list_name in CONTAINER_LISTS
        for c in (pod.get(list_name) or [])
    ]
    if not containers:
        problems.append(f"{where}: the pod has no containers; the render is not what this check expects")
    for list_name, container in containers:
        name = f"{where} {list_name}[{container.get('name', '?')}]"
        ctx = container.get("securityContext") or {}
        non_root = ctx.get("runAsNonRoot")
        if non_root is False:
            problems.append(f"{name}: runAsNonRoot: false overrides the pod's setting")
        elif not (pod_non_root or non_root is True):
            problems.append(f"{name}: runAsNonRoot is not true on the pod or the container (pod has {pod_ctx.get('runAsNonRoot')!r})")
        if ctx.get("runAsUser") == 0:
            problems.append(f"{name}: runAsUser: 0")
        if ctx.get("readOnlyRootFilesystem") is not True:
            problems.append(f"{name}: readOnlyRootFilesystem is {ctx.get('readOnlyRootFilesystem')!r}, expected true")
        if ctx.get("allowPrivilegeEscalation") is not False:
            problems.append(f"{name}: allowPrivilegeEscalation is {ctx.get('allowPrivilegeEscalation')!r}, expected false")
        if ctx.get("privileged") is True:
            problems.append(f"{name}: privileged: true")
        caps = ctx.get("capabilities") or {}
        drop = caps.get("drop") or []
        if "ALL" not in drop:
            problems.append(f"{name}: capabilities.drop is {drop!r}, expected it to contain ALL")
        if caps.get("add"):
            problems.append(f"{name}: capabilities.add is {caps.get('add')!r}, expected none")
    return problems


def check_documents(docs) -> tuple[list[str], int]:
    """The problems across `docs`, and how many workloads were checked."""
    problems: list[str] = []
    workloads = 0
    for doc in docs:
        if not isinstance(doc, dict):
            continue
        kind = doc.get("kind")
        path = POD_PATHS.get(kind)
        if path is None:
            continue
        workloads += 1
        where = f"{kind}/{_get(doc, ('metadata', 'name')) or '?'}"
        pod = _get(doc, path)
        if not isinstance(pod, dict):
            problems.append(f"{where}: no pod spec at {'.'.join(path)}")
            continue
        problems.extend(check_pod(where, pod))
    if workloads == 0:
        problems.append("no workload (StatefulSet, Deployment, Pod, ...) in the render; nothing was checked")
    return problems, workloads


def main(argv: list[str]) -> int:
    if not argv:
        print("usage: scripts/check-chart-security.py RENDERED.yaml [RENDERED.yaml ...]")
        return 2
    failed = False
    for file in argv:
        try:
            with open(file, encoding="utf-8") as f:
                docs = list(yaml.safe_load_all(f))
        except (OSError, UnicodeError, yaml.YAMLError) as e:
            print(f"chart security check: cannot read {file}: {e}")
            return 2
        problems, workloads = check_documents(docs)
        if problems:
            failed = True
            print(f"chart security check: {file} renders a workload that can run as root, write its root filesystem or hold capabilities:")
            for p in problems:
                print(f"  {p}")
        else:
            print(f"chart security check: {file}: {workloads} workload(s) run non-root, read-only, with every capability dropped")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
