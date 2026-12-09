"""Tests for scripts/check-chart-security.py.

Each test starts from a workload that passes, removes or overrides one
setting, and asserts the check fails naming it. The rendered chart itself is
checked in the helm CI job, which has `helm`; these run without it. Needs
PyYAML (scripts/compat/requirements.txt). Run from the repository root:

    python3 -m unittest discover -s scripts/tests -p 'test_check_chart_security.py' -v
"""

from __future__ import annotations

import copy
import importlib.util
import pathlib
import sys
import unittest

SCRIPT = pathlib.Path(__file__).resolve().parent.parent / "check-chart-security.py"


def load():
    spec = importlib.util.spec_from_file_location("check_chart_security", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


MOD = load()

CONTAINER_CTX = {
    "allowPrivilegeEscalation": False,
    "readOnlyRootFilesystem": True,
    "capabilities": {"drop": ["ALL"]},
}
GOOD = {
    "kind": "StatefulSet",
    "metadata": {"name": "vtop"},
    "spec": {
        "template": {
            "spec": {
                "securityContext": {"runAsNonRoot": True, "runAsUser": 10001},
                "containers": [{"name": "vtop-node", "securityContext": copy.deepcopy(CONTAINER_CTX)}],
            }
        }
    },
}


def pod(doc):
    return doc["spec"]["template"]["spec"]


def ctx(doc, i=0):
    return pod(doc)["containers"][i]["securityContext"]


class ChartSecurity(unittest.TestCase):
    def assert_refused(self, doc, needle):
        problems, _ = MOD.check_documents([doc])
        self.assertTrue(any(needle in p for p in problems), f"expected a problem naming {needle!r}, got {problems}")

    def test_the_good_workload_passes(self):
        problems, workloads = MOD.check_documents([GOOD, {"kind": "Service", "metadata": {"name": "vtop"}}])
        self.assertEqual(problems, [])
        self.assertEqual(workloads, 1)

    def test_runasnonroot_removed_from_the_pod_is_refused(self):
        doc = copy.deepcopy(GOOD)
        del pod(doc)["securityContext"]["runAsNonRoot"]
        self.assert_refused(doc, "runAsNonRoot is not true")

    def test_runasnonroot_on_the_container_alone_is_enough(self):
        doc = copy.deepcopy(GOOD)
        del pod(doc)["securityContext"]["runAsNonRoot"]
        ctx(doc)["runAsNonRoot"] = True
        self.assertEqual(MOD.check_documents([doc])[0], [])

    def test_a_container_turning_runasnonroot_off_is_refused(self):
        doc = copy.deepcopy(GOOD)
        ctx(doc)["runAsNonRoot"] = False
        self.assert_refused(doc, "runAsNonRoot: false")

    def test_uid_zero_is_refused_on_the_pod_and_on_a_container(self):
        doc = copy.deepcopy(GOOD)
        pod(doc)["securityContext"]["runAsUser"] = 0
        self.assert_refused(doc, "the pod sets runAsUser: 0")
        doc = copy.deepcopy(GOOD)
        ctx(doc)["runAsUser"] = 0
        self.assert_refused(doc, "runAsUser: 0")

    def test_a_writable_root_filesystem_is_refused(self):
        for value in (False, None):
            doc = copy.deepcopy(GOOD)
            if value is None:
                del ctx(doc)["readOnlyRootFilesystem"]
            else:
                ctx(doc)["readOnlyRootFilesystem"] = value
            with self.subTest(value=value):
                self.assert_refused(doc, "readOnlyRootFilesystem")

    def test_privilege_escalation_is_refused(self):
        doc = copy.deepcopy(GOOD)
        del ctx(doc)["allowPrivilegeEscalation"]
        self.assert_refused(doc, "allowPrivilegeEscalation")

    def test_capabilities_kept_or_added_are_refused(self):
        doc = copy.deepcopy(GOOD)
        ctx(doc)["capabilities"] = {"drop": ["NET_RAW"]}
        self.assert_refused(doc, "capabilities.drop")
        doc = copy.deepcopy(GOOD)
        ctx(doc)["capabilities"]["add"] = ["NET_ADMIN"]
        self.assert_refused(doc, "capabilities.add")

    def test_a_privileged_container_is_refused(self):
        doc = copy.deepcopy(GOOD)
        ctx(doc)["privileged"] = True
        self.assert_refused(doc, "privileged: true")

    def test_a_new_container_without_a_security_context_is_refused(self):
        for list_name in ("containers", "initContainers", "ephemeralContainers"):
            doc = copy.deepcopy(GOOD)
            pod(doc).setdefault(list_name, []).append({"name": "sidecar"})
            with self.subTest(list_name=list_name):
                self.assert_refused(doc, f"{list_name}[sidecar]")

    def test_every_workload_kind_is_read(self):
        bare_pod = {"containers": [{"name": "c"}]}
        for kind, path in MOD.POD_PATHS.items():
            doc = {"kind": kind, "metadata": {"name": "w"}}
            node = doc
            for key in path[:-1]:
                node = node.setdefault(key, {})
            node[path[-1]] = copy.deepcopy(bare_pod)
            with self.subTest(kind=kind):
                self.assert_refused(doc, f"{kind}/w")
        for kind in ("Pod", "StatefulSet", "Deployment", "DaemonSet", "ReplicaSet", "ReplicationController", "Job", "CronJob"):
            self.assertIn(kind, MOD.POD_PATHS, f"{kind} is a workload the check must read")

    def test_an_unreadable_render_exits_2(self):
        import io
        import tempfile
        from contextlib import redirect_stdout
        with tempfile.NamedTemporaryFile(suffix=".yaml") as f:
            f.write(b"kind: Pod\nmetadata: {name: \xff\xfe}\n")
            f.flush()
            out = io.StringIO()
            with redirect_stdout(out):
                self.assertEqual(MOD.main([f.name]), 2, out.getvalue())
            self.assertIn("cannot read", out.getvalue())

    def test_a_render_with_no_workload_fails_rather_than_passing_empty(self):
        problems, workloads = MOD.check_documents([{"kind": "Service"}, None])
        self.assertEqual(workloads, 0)
        self.assertTrue(problems)


if __name__ == "__main__":
    unittest.main()
