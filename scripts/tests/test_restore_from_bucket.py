"""Tests for scripts/restore-from-bucket.py.

Run from the repository root:

    python3 -m unittest discover -s scripts/tests -p 'test_restore_from_bucket.py'

Each case writes a bucket as the engine would, restores it, and compares the bytes. That the engine really writes such a
bucket is tested with the engine itself, in crates/vtop-cli/tests/restore_from_bucket.rs.
"""

import gzip
import hashlib
import importlib.util
import io
import json
import os
import pathlib
import random
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from unittest import mock

SCRIPT = pathlib.Path(__file__).resolve().parents[1] / "restore-from-bucket.py"

_spec = importlib.util.spec_from_file_location("restore_from_bucket", SCRIPT)
tool = importlib.util.module_from_spec(_spec)
sys.modules["restore_from_bucket"] = tool
_spec.loader.exec_module(tool)

LOG = "/var/log/app.log"


class Bucket(unittest.TestCase):
    def setUp(self):
        self.dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.dir.cleanup)
        self.root = pathlib.Path(self.dir.name)
        self.batches = 0

    def put(self, progress, data, records, host="", compression="none", tenant="default", damage=False):
        """One batch, a second later than the one before."""
        self.batches += 1
        stored = gzip.compress(data) if compression == "gzip" else data
        digest = hashlib.sha256(stored).hexdigest()
        source = progress.get("path") or progress["topic"]
        prefix = f"tenant={tenant}/hour={self.batches % 3}"
        batch = f"vtop-20261225T{self.batches:06}Z-s-{self.batches}"
        name = f"{batch}.raw"
        if host:
            def safe(name):
                return tool.re.sub(r"[^A-Za-z0-9_-]", "_", name)

            def short(name, kept):
                return f"{safe(name)[-kept:]}-{hashlib.sha256(name.encode()).hexdigest()[:16]}"
            # As build_object_name in crates/vtop-core/src/batch.rs: the first that fits.
            for tokens in ((safe(host), safe(source)), (safe(host), short(source, 48)),
                           (short(host, 24), short(source, 24))):
                span = f"b{progress['start_byte']}-{progress['end_byte']}"
                name = f"vtop-{tokens[0]}-{tokens[1]}-{span}-i{progress['inode']}-{digest[:32]}"
                if len(name) <= 200:
                    break
            name += ".raw"
        manifest = {
            "protocol": "VTOP", "version": "0.4", "batch_id": batch, "tenant": tenant,
            "source_type": progress["source_type"], "source_name": source, "compression": compression,
            "record_count": records, "source_progress": progress,
            "object": {"uri": f"s3://bkt/{prefix}/{name}", "size_bytes": len(stored),
                       "checksum_algorithm": "sha256", "checksum": digest},
            "manifest": {"uri": f"s3://bkt/{prefix}/{batch}.manifest.json"},
            "created_at": f"2026-12-25T00:00:{self.batches:02}Z",
        }
        at = self.root / "bkt" / prefix
        at.mkdir(parents=True, exist_ok=True)
        (at / name).write_bytes(b"x" + stored[1:] if damage else stored)
        (at / f"{batch}.manifest.json").write_text(json.dumps(manifest))
        return manifest

    def at(self, uri):
        return self.root / uri.split("://")[1]

    def change(self, manifest, **fields):
        """Write a manifest again with other fields."""
        self.at(manifest["manifest"]["uri"]).write_text(json.dumps({**manifest, **fields}))

    def file(self, start, data, path=LOG, inode=7, kind="file", size=0, **how):
        progress = {"source_type": kind, "path": path, "inode": inode, "start_byte": start,
                    "end_byte": start + len(data), "file_size": size or start + len(data)}
        return self.put(progress, data, data.count(b"\n"), **how)

    def kafka(self, start, values, end=None, **how):
        progress = {"source_type": "kafka", "topic": "events", "partition": 3, "start_offset": start,
                    "end_offset": start + len(values) - 1 if end is None else end}
        return self.put(progress, b"".join(v + b"\n" for v in values), len(values), **how)

    def restore(self, files, problems=(), notes=()):
        out = self.root / f"out{self.batches}"
        said, wrong = io.StringIO(), io.StringIO()
        with redirect_stdout(said), redirect_stderr(wrong):
            status = tool.main(["--archive", str(self.root / "bkt"), "--out", str(out)])
        found = {str(p.relative_to(out)): p.read_bytes() for p in out.rglob("*") if p.is_file()}
        files = {name if name.startswith(tool.UNPLACED) else f"default/{name}": data for name, data in files.items()}
        self.assertEqual(found, files, wrong.getvalue())
        lines = wrong.getvalue().splitlines()
        self.assertEqual(len(lines), len(notes) + len(problems), lines)
        wanted = [("NOTE: ", words) for words in notes] + [("PROBLEM: ", words) for words in problems]
        for line, (kind, words) in zip(lines, wanted):
            self.assertTrue(line.startswith(kind), line)
            self.assertIn(words, line)
        self.assertEqual(status, 1 if problems else 0)
        return said.getvalue()


class Files(Bucket):
    def test_ranges_are_put_in_order_whatever_order_they_were_archived_in(self):
        self.file(0, b"one\n")
        self.file(8, b"three\n", compression="gzip")
        self.file(4, b"two\n")
        self.file(0, b"spooled\n", path="/spool/a", kind="syslog_spool")
        self.restore({"file/var/log/app.log": b"one\ntwo\nthree\n", "syslog_spool/spool/a": b"spooled\n"})

    def test_a_range_archived_twice_is_written_once(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n")
        self.file(0, b"one\ntwo\n")
        self.file(4, b"two\nthree\n")
        self.restore({"file/var/log/app.log": b"one\ntwo\nthree\n"})

    def test_a_renamed_file_is_one_file(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n", path=LOG + ".1")
        self.file(0, b"new\n", inode=8)
        said = self.restore({"file/var/log/app.log~1": b"one\ntwo\n", "file/var/log/app.log~2": b"new\n"})
        self.assertIn("also named /var/log/app.log.1", said)

    def test_a_file_cut_to_nothing_and_written_again_is_two(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n")
        self.file(0, b"uno\n")
        self.file(4, b"dos\ntres\n")
        self.restore({"file/var/log/app.log~1": b"one\ntwo\n", "file/var/log/app.log~2": b"uno\ndos\ntres\n"},
                     notes=["app.log~2: 1 range(s) were put here by their order alone"])

    def test_two_files_of_one_path_that_begin_alike(self):
        self.file(0, b"head\n")
        self.file(5, b"one\n")
        self.file(0, b"head\n")
        self.file(5, b"two\n")
        self.restore({"file/var/log/app.log~1": b"head\none\n", "file/var/log/app.log~2": b"head\ntwo\n"})

    def test_a_new_file_on_a_reused_inode_is_another_file(self):
        self.file(0, b"head\n", path="/d/1.csv")
        self.file(0, b"head\nmore\n", path="/d/2.csv")
        self.restore({"file/d/1.csv": b"head\n", "file/d/2.csv": b"head\nmore\n"})

    def test_two_hosts_with_the_same_path_and_inode(self):
        self.file(0, b"from a\n", host="edge-a")
        self.file(0, b"from b\n", host="edge-b")
        self.file(7, b"again a\n", host="edge-a")
        self.restore({"file/var/log/app.log~1": b"from a\nagain a\n", "file/var/log/app.log~2": b"from b\n"})

    def test_names_that_hold_what_looks_like_a_range(self):
        path = "/var/log/app-b0-4-x.log"
        for a, b in (("edge-a", "edge-b"), ("rack-b0-4-a", "rack-b0-4"), ("edge-b4-8", "edge-b4-8-i7-ab")):
            with self.subTest(a):
                self.setUp()
                for data, more, host in ((b"one\n", b"two\n", a), (b"uno\n", b"due\n", b)):
                    self.file(0, data, path=path, host=host)
                    self.file(4, more, path=path, host=host)
                self.restore({f"file{path}~1": b"one\ntwo\n", f"file{path}~2": b"uno\ndue\n"})

    def test_a_file_renamed_when_objects_began_to_name_their_engine(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n", path=LOG + ".1", host="edge")
        self.restore({"file" + LOG: b"one\ntwo\n"})

    def test_an_object_without_an_engine_and_two_engines_with_its_inode(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n", path=LOG + ".1", host="edge")
        self.file(4, b"six\n", path=LOG + ".2", host="core")
        first = "file" + LOG
        self.restore({first: b"one\n", first + ".1": b"two\n", first + ".2": b"six\n"},
                     ["app.log.1: bytes 0..4 are not", "app.log.2: bytes 0..4 are not"])

    def long_names(self, *engines):
        """Four bytes and eight of one file, under a name that gets too long between the two."""
        path = "/var/log/" + "d" * 180 + "/app.log"
        for engine in engines:
            engine = engine.ljust(88, "x")
            first = self.file(0, b"one\n", path=path, host=engine)
            second = self.file(4, b"two\nmore", path=path, host=engine)
            names = [tool.engine_of(m["object"]["uri"], path, *at) for m, at in ((first, (0, 4)), (second, (4, 12)))]
            self.assertEqual(names[1], tool.shortened(engine, 24))
            self.assertNotEqual(names[0], names[1])
        return "file" + path

    def test_an_engine_whose_name_is_shortened_from_some_offset_on(self):
        for engine in ("edge-", "edge.dc1.example.org-"):
            with self.subTest(engine):
                self.setUp()
                self.restore({self.long_names(engine): b"one\ntwo\nmore"})

    def test_a_shortened_engine_name_that_can_only_be_guessed(self):
        name = self.long_names("edge_1.example-")
        self.restore({name: b"one\ntwo\nmore"}, ["were taken for one engine: they end alike"])

    def test_two_engines_whose_shortened_names_end_alike(self):
        name = self.long_names("a-", "b-")
        self.restore({f"{name}~1": b"one\ntwo\nmore", f"{name}~2": b"one\ntwo\nmore"})

    def test_a_name_that_is_used_again_with_the_inode_of_another(self):
        self.file(0, b"head\n", path="/d/1.log")
        self.file(0, b"uno\n\n", path="/d/2.log")
        self.file(5, b"more\n", path="/d/2.log")
        self.restore({"file/d/1.log": b"head\n", "file/d/2.log": b"uno\n\nmore\n"}, notes=["/d/2.log: 1 range(s)"])

    def test_two_disks_with_the_same_inode(self):
        self.file(0, b"one\n", path="/mnt1/a.log")
        self.file(4, b"two\n", path="/mnt2/b.log")
        self.restore({"file/mnt1/a.log": b"one\ntwo\n"}, ["begins where that ends, but is in another directory"])

    def test_what_the_file_still_held_is_a_note(self):
        self.file(0, b"one\n", size=900)
        self.restore({"file/var/log/app.log": b"one\n"}, notes=["at least 900 bytes when it was last read; 4..900"])

    def test_a_batch_of_several_reads_from_before_0_3(self):
        self.file(0, b"one\n")
        manifest = self.file(4, b"two\nthree\n")
        self.change(manifest, version="0.2", source_progress={**manifest["source_progress"], "start_byte": 8})
        self.restore({"file/var/log/app.log": b"one\ntwo\nthree\n"})

    def test_the_order_goes_by_time_and_not_by_text(self):
        for when, data in [("00:00:00.5Z", b"new\n"), ("00:00:00Z", b"old\n"), ("00:00:00.25Z", b"mid\n")]:
            self.change(self.file(0, data), created_at=f"2026-12-25T{when}")
        log = "file/var/log/app.log~"
        self.restore({log + "1": b"old\n", log + "2": b"mid\n", log + "3": b"new\n"})

    def test_what_is_missing_is_said(self):
        self.file(0, b"one\n")
        self.file(8, b"three\n")
        self.restore({"file/var/log/app.log": b"one\nthree\n"}, ["bytes 4..8 are not in the archive"])

    def test_the_rest_of_a_copy_names_the_original(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n", path=LOG + ".1", inode=9)
        self.restore({"file/var/log/app.log": b"one\n", "file/var/log/app.log.1": b"two\n"},
                     ["bytes 0..4 are not in the archive; /var/log/app.log ends there"])

    def test_a_piece_that_fits_two_files_is_said(self):
        self.file(0, b"one\n")
        self.file(0, b"uno\n")
        self.file(4, b"two\n")
        self.restore({"file/var/log/app.log~1": b"one\n", "file/var/log/app.log~2": b"uno\ntwo\n"},
                     ["fits more than one file"])


    def test_a_range_that_equals_one_of_the_old_file_stays_in_the_new_one(self):
        self.file(0, b"aaa\n")
        self.file(4, b"ok \n")
        self.file(0, b"xxx\n")
        self.file(4, b"ok \n")
        self.file(8, b"new\n")
        self.restore({"file/var/log/app.log~1": b"aaa\nok \n", "file/var/log/app.log~2": b"xxx\nok \nnew\n"},
                     ["fits more than one file"] * 2)

    def test_a_heartbeat_does_not_join_two_files(self):
        beat, log = b"alive\n", "file/var/log/app.log~"
        for start in (b"start A\n", b"start B\n"):
            self.file(0, start + beat)
            self.file(14, beat)
        self.file(20, b"disk failed!!\n")
        self.restore({log + "1": b"start A\n" + beat * 2, log + "2": b"start B\n" + beat * 2 + b"disk failed!!\n"},
                     ["fits more than one file"] * 2)

    def test_the_name_decides_where_the_bytes_are_equal(self):
        for name in ("1", "2"):
            self.file(0, b"no%s\n" % name.encode(), path=f"/d/{name}.log")
            self.file(4, b"ok \n", path=f"/d/{name}.log")
        self.file(8, b"end\n", path="/d/2.log")
        self.restore({"file/d/1.log": b"no1\nok \n", "file/d/2.log": b"no2\nok \nend\n"},
                     notes=["/d/2.log: 2 range(s)"])

    def test_a_renamed_spool_read_again_in_several_ranges(self):
        spool = {"kind": "syslog_spool"}
        self.file(0, b"one\ntw\n", **spool)
        self.file(0, b"one\n", path=LOG + ".1", **spool)
        self.file(4, b"tw\n", path=LOG + ".1", **spool)
        self.file(7, b"end\n", path=LOG + ".1", **spool)
        at = "syslog_spool/var/log/app.log"
        self.restore({at: b"one\ntw\n", at + ".1": b"one\ntw\nend\n"}, notes=["app.log.1: 2 range(s)"])

    def test_a_range_that_comes_late_is_said(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n")
        self.file(0, b"u\n")
        self.file(8, b"three\n")
        self.restore({"file/var/log/app.log~1": b"one\ntwo\nthree\n", "file/var/log/app.log~2": b"u\n"},
                     ["fits an older file"])

    def test_a_third_file_that_goes_on_like_the_first_is_said(self):
        self.file(0, b"no\n")
        self.file(3, b"ok\nok\na\n")
        self.file(0, b"no\nno\na\n")
        self.file(0, b"no\nno\n")
        self.file(6, b"ok\n")
        self.restore({"file/var/log/app.log~1": b"no\nok\nok\na\n", "file/var/log/app.log~2": b"no\nno\na\n"},
                     ["fits an older file"])

    def test_three_files_that_begin_alike_are_numbered_by_age(self):
        for row in (b"r1\n", b"r2\n", b"r3\n"):
            self.file(0, b"head\n")
            self.file(5, row)
        self.restore({f"file/var/log/app.log~{n}": b"head\nr%d\n" % n for n in (1, 2, 3)})


class Damage(Bucket):
    def test_a_damaged_object_is_not_used(self):
        self.file(0, b"one\n")
        self.file(4, b"two\n", damage=True)
        self.restore({"file/var/log/app.log": b"one\n"}, ["does not match the checksum (sha256)"])

    def test_a_damaged_object_with_a_good_twin_is_no_problem(self):
        self.file(0, b"one\n", damage=True)
        self.file(0, b"one\n")
        self.restore({"file/var/log/app.log": b"one\n"}, notes=["s-2 has the same bytes, and they were taken"])

    def test_a_good_twin_in_another_file_gives_its_bytes_and_not_its_place(self):
        self.file(0, b"aaa\n")
        self.file(4, b"ok \n")
        self.file(0, b"xxx\n")
        self.file(4, b"ok \n", damage=True)
        self.file(8, b"new\n")
        self.restore({"file/var/log/app.log~1": b"aaa\nok \n", "file/var/log/app.log~2": b"xxx\nok \nnew\n"},
                     ["fits more than one file"] * 2, ["s-2 has the same bytes"])

    def test_each_manifest_of_one_object_is_checked(self):
        def said_of(change, problems=(), notes=(), values=False):
            self.setUp()
            # Its name sorts after the first, so that the object was read when it is looked at.
            first = self.kafka(0, [b"one", b"two"]) if values else self.file(0, b"one\ntwo\n")
            second = {**first, "batch_id": "z-again", **change(first)}
            uri = first["manifest"]["uri"].replace(first["batch_id"], "z-again")
            self.at(uri).write_text(json.dumps({**second, "manifest": {"uri": uri}}))
            self.restore({"kafka/events/3" if values else "file" + LOG: b"one\ntwo\n"}, problems, notes)

        def stored(**fields):
            return lambda first: {"object": {**first["object"], **fields}}

        said_of(lambda first: {})
        said_of(stored(checksum="0" * 64), ["(z-again) is not restored: its object does not match the checksum"])
        said_of(stored(size_bytes=9), notes=["(z-again): its object has 8 bytes, not 9."])
        said_of(lambda first: {"compression": "gzip"}, notes=["(z-again): its object cannot be decompressed"])
        said_of(lambda first: {"source_progress": {**first["source_progress"], "end_byte": 9}},
                ["(z-again) is not restored: its object holds 8 bytes for a range of 9"])
        said_of(lambda first: {"record_count": 3}, notes=["(z-again): its object holds fewer than 3 records"], values=True)

    def test_a_directory_that_is_a_link(self):
        self.file(0, b"one\n")
        (self.root / "bkt" / "more").symlink_to(self.root)
        self.restore({"file/var/log/app.log": b"one\n"}, ["more is a symbolic link to a directory"])

    def test_an_object_name_that_no_file_can_have(self):
        self.file(0, b"one\n")
        manifest = self.file(4, b"two\n")
        self.change(manifest, object={**manifest["object"], "uri": "s3://bkt/tenant=default/\ud800"})
        self.restore({"file/var/log/app.log": b"one\n"},
                     ["1 object(s) have no manifest here", "its object cannot be read"])

    def test_an_object_that_is_gone(self):
        manifest = self.file(0, b"one\n")
        (self.root / manifest["object"]["uri"].split("://")[1]).unlink()
        self.restore({}, ["its object cannot be read"])

    def test_an_object_shorter_than_its_range(self):
        progress = {"source_type": "file", "path": LOG, "inode": 7, "start_byte": 0, "end_byte": 9}
        self.put(progress, b"one\n", 1)
        self.restore({}, ["holds 4 bytes for a range of 9"])

    def test_a_path_that_leads_out_is_refused(self):
        self.file(0, b"one\n", path="/var/../../../x")
        self.restore({"vtop-unplaced/1": b"one\n"}, ["leads out of the output directory"])
        self.assertFalse((self.root / "x").exists())

    def test_a_tenant_or_a_source_type_that_leads_out_is_refused(self):
        out = str(self.root / "elsewhere")
        manifests = [self.file(0, b"%d\n" % n) for n in range(4)]
        for manifest, tenant in zip(manifests, ["../../../esc", out, "", ".."]):
            self.change(manifest, tenant=tenant)
        kind = self.file(0, b"one\n")
        self.change(kind, source_progress={**kind["source_progress"], "source_type": "../../../esc"})
        self.restore({f"vtop-unplaced/{n}": b"%d\n" % at for n, at in zip(range(1, 5), [2, 3, 0, 1])},
                     ["source_type is '../../../esc'"] + ["leads out"] * 4)
        self.assertEqual(sorted(p.name for p in self.root.iterdir()), ["bkt", f"out{self.batches}"])

    def test_names_that_cannot_stand_beside_each_other(self):
        self.file(0, b"file\n", path="/l/a", inode=1)
        self.file(0, b"below\n", path="/l/a/b", inode=2)
        self.file(0, b"long\n", path="/l/" + "n" * 300, inode=3)
        self.file(0, b"x\n", path="/l/t", inode=4)
        self.file(0, b"y\n", path="/l/t", inode=5)
        self.file(0, b"z\n", path="/l/t~1", inode=6)
        self.restore({"file/l/a": b"file\n", "file/l/t~1": b"x\n", "file/l/t~2": b"y\n", "vtop-unplaced/1": b"below\n",
                      "vtop-unplaced/2": b"long\n", "vtop-unplaced/3": b"z\n"}, ["its name cannot be used"] * 3)

    def test_a_name_cannot_write_a_line_of_its_own(self):
        self.file(4, b"one\n", path="/a\nPROBLEM: b")
        self.restore({"file/a\nPROBLEM: b": b"one\n"}, ["/a\\nPROBLEM: b: bytes 0..4 are not in the archive"])

    def test_a_damaged_object_is_not_covered_by_the_range_of_another_file(self):
        self.file(0, b"one\n")
        self.file(0, b"uno\n", damage=True)
        self.file(4, b"dos\n")
        self.restore({"file/var/log/app.log": b"one\ndos\n"}, ["0..4 (vtop-20261225T000002Z-s-2) is not restored"])

    def test_objects_that_only_their_size_speaks_for(self):
        self.change(manifest := self.file(0, b"one\n"), object={**manifest["object"], "checksum_algorithm": "none"})
        self.restore({"file/var/log/app.log": b"one\n"}, ["1 object(s) were checked by their size only"])

    def test_a_blake3_checksum_is_compared_where_a_program_can(self):
        manifest = self.file(0, b"one\n")
        self.change(manifest, object={**manifest["object"], "checksum_algorithm": "blake3", "checksum": "aa"})
        with mock.patch.dict(os.environ, {"PATH": str(self.root)}):
            self.restore({"file/var/log/app.log": b"one\n"}, ["there is no b3sum here"])
            program = self.root / "b3sum"
            program.write_text("#!/bin/sh\necho aa\n")
            program.chmod(0o755)
            self.batches += 1
            self.restore({"file/var/log/app.log": b"one\n"})
            program.write_text("#!/bin/sh\necho bb\n")
            self.batches += 1
            self.restore({}, ["does not match the checksum (blake3)"])

    def test_one_bad_manifest_does_not_stop_the_others(self):
        self.file(0, b"one\n")
        broken = [self.file(0, b"x\n", path=f"/{n}") for n in range(7)]
        self.at(broken[0]["manifest"]["uri"]).write_text("{")
        self.at(broken[1]["manifest"]["uri"]).write_text("[]")
        self.change(broken[2], source_progress={**broken[2]["source_progress"], "inode": [1]})
        self.change(broken[3], created_at=5)
        self.change(broken[4], version="0.9")
        self.change(broken[5], source_progress={**broken[5]["source_progress"], "start_byte": -1})
        self.change(broken[6], object=None)
        out = self.root / "out"
        wrong = io.StringIO()
        with redirect_stdout(io.StringIO()), redirect_stderr(wrong):
            self.assertEqual(tool.main(["--archive", str(self.root / "bkt"), "--out", str(out)]), 1)
        self.assertEqual((out / "default/file/var/log/app.log").read_bytes(), b"one\n")
        for words in ["its inode is [1]", "its created_at is 5", "version is '0.9'", "its range is -1..2",
                      "its object is None", "not a manifest of this engine"]:
            self.assertIn(words, wrong.getvalue())
        # Each object of a manifest that cannot be read is an object without one.
        self.assertIn("object(s) have no manifest here", wrong.getvalue())

    def test_a_stored_object_that_does_not_decompress(self):
        manifest = self.file(0, b"one\n", compression="gzip")
        stored = self.at(manifest["object"]["uri"])
        torn = stored.read_bytes()[:12] + b"\xff" * 20
        stored.write_bytes(torn)
        self.change(manifest, object={**manifest["object"], "size_bytes": len(torn),
                                      "checksum": hashlib.sha256(torn).hexdigest()})
        self.restore({}, ["cannot be decompressed"])

    def test_a_copy_of_a_prefix_alone(self):
        # `aws s3 sync s3://bkt/tenant=default/ copy` leaves the prefix out of the names.
        for start in (0, 2, 4):
            self.file(start, b"%d\n" % (start // 2 + 1))
        bucket = self.root / "bkt"
        (bucket / "tenant=default").rename(self.root / "copy")
        bucket.rmdir()
        (self.root / "copy").rename(bucket)
        self.restore({"file/var/log/app.log": b"1\n2\n3\n"})
        # Every hour copied by itself into one directory.
        for hour in list(bucket.iterdir()):
            for file in list(hour.iterdir()):
                file.rename(bucket / file.name)
            hour.rmdir()
        self.batches += 1
        self.restore({"file/var/log/app.log": b"1\n2\n3\n"})

    def test_a_copy_of_a_prefix_that_leaves_an_object_out(self):
        manifest = self.file(0, b"1\n")
        at = self.at(manifest["manifest"]["uri"])
        manifest["object"]["uri"] = "s3://bkt/elsewhere/vtop-1.raw"
        self.change(manifest)
        at.rename(self.root / "bkt" / at.name)
        self.at("s3://bkt/tenant=default").rename(self.root / "gone")
        self.restore({}, problems=["its object is at elsewhere/vtop-1.raw in the bucket"])

    def test_a_manifest_that_was_moved_in_a_whole_copy(self):
        self.file(0, b"1\n")
        at = self.at(self.file(2, b"2\n")["manifest"]["uri"])
        at.rename(self.root / "bkt" / at.name)
        self.restore({"file/var/log/app.log": b"1\n"}, problems=["it belongs at tenant=default/", "have no manifest here"])
        (self.root / "bkt" / at.name).rename(self.root / "bkt" / "other.manifest.json")
        self.batches += 1
        self.restore({"file/var/log/app.log": b"1\n"}, problems=["it belongs at tenant=default/", "have no manifest here"])

    def test_the_checksum_files_of_a_localfs_archive_are_no_objects(self):
        manifest = self.file(0, b"one\n")
        for what in ("object", "manifest"):
            stored = self.at(manifest[what]["uri"])
            stored.with_name(stored.name + ".vtopck").write_text("{}")
        self.restore({"file/var/log/app.log": b"one\n"})

    def test_an_object_without_its_manifest(self):
        self.file(0, b"one\n")
        self.at(self.file(4, b"two\n")["manifest"]["uri"]).unlink()
        self.restore({"file/var/log/app.log": b"one\n"}, ["1 object(s) have no manifest here"])

    @unittest.skipIf(os.geteuid() == 0, "root can list every directory")
    def test_a_directory_that_cannot_be_listed(self):
        self.file(0, b"one\n")
        closed = self.at(self.file(4, b"two\n")["object"]["uri"]).parent
        closed.chmod(0)
        self.addCleanup(closed.chmod, 0o755)
        self.restore({"file/var/log/app.log": b"one\n"}, ["cannot be listed"])

    def test_nothing_there(self):
        (self.root / "bkt").mkdir()
        self.restore({}, ["no manifest found"])


class Kafka(Bucket):
    def test_values_in_offset_order_without_the_repeated_ones(self):
        self.kafka(100, [b"a", b"b"])
        self.kafka(103, [b"d"], compression="gzip")
        self.kafka(101, [b"b", b"c\r", b"d"])
        self.restore({"kafka/events/3": b"a\nb\nc\r\nd\n"})

    def test_a_topic_that_was_made_again_is_two(self):
        self.kafka(0, [b"a", b"b"])
        self.kafka(0, [b"x"])
        self.restore({"kafka/events/3~1": b"a\nb\n", "kafka/events/3~2": b"x\n"})

    def test_a_topic_that_was_made_again_and_holds_an_equal_record(self):
        self.kafka(0, [b"old"])
        self.kafka(1, [b"ok"])
        self.kafka(0, [b"new"])
        self.kafka(1, [b"ok"])
        self.kafka(2, [b"new3"])
        self.restore({"kafka/events/3~1": b"old\nok\n", "kafka/events/3~2": b"new\nok\nnew3\n"},
                     ["fits more than one file"] * 2)

    def test_a_topic_that_was_made_again_and_begins_alike(self):
        self.kafka(0, [b"hello"])
        self.kafka(1, [b"old"])
        self.kafka(0, [b"hello"])
        self.kafka(1, [b"new"])
        self.restore({"kafka/events/3~1": b"hello\nold\n", "kafka/events/3~2": b"hello\nnew\n"},
                     ["has the records that an older topic had at these offsets"])

    def test_offsets_without_a_record_are_said(self):
        self.kafka(0, [b"a"])
        self.kafka(5, [b"b"])
        self.restore({"kafka/events/3": b"a\nb\n"}, ["offsets 1..5 are not in the archive"])

    def test_a_value_with_a_newline_is_kept_whole(self):
        self.kafka(0, [b"a\nb"])
        self.kafka(1, [b"c"])
        self.kafka(0, [b"a\nb"])
        self.restore({"kafka/events/3": b"a\nb\nc\n"})


    def test_offsets_without_a_record_inside_an_object(self):
        self.kafka(0, [b"a", b"b"], end=9)
        self.restore({"kafka/events/3": b"a\nb\n"}, ["8 of the offsets 0..10 have no record"])

    def test_a_part_of_a_compacted_range_read_again(self):
        self.kafka(0, [b"a", b"c"], end=2)
        self.kafka(1, [b"c", b"d"], end=3)
        self.restore({"kafka/events/3~1": b"a\nc\n", "kafka/events/3~2": b"c\nd\n"},
                     ["1 of the offsets 0..3", "its records can be there twice", "1 of the offsets 1..4"])

    def test_more_records_than_offsets(self):
        self.kafka(4, [b"a", b"b", b"c"], end=5)
        self.restore({"kafka/events/3": b"a\nb\nc\n"}, ["holds 3 records, more than it has offsets"])

    def test_fewer_records_than_the_manifest_says(self):
        manifest = self.kafka(0, [b"a", b"b"])
        self.change(manifest, record_count=3)
        self.restore({}, ["holds fewer than 3 records"])


class AnyHistory(Bucket):
    """Where no range is missing, a wrong result is not silent. operate/restore.md says what is when one is."""

    def history(self, pick, kafka):
        """Appends, cuts, renames and lost ledgers, with few different lines so that ranges are often equal. At one
        point an upgrade puts the engine into the names of the objects. Returns what each file held."""
        words = [b"ok\n", b"no\n", b"a\n", b"long\n"][: pick.randint(2, 4)]
        path, held, read, all_held = LOG, [], 0, []
        steps, upgrade = pick.randint(3, 9), pick.randint(0, 9)
        for step in range(steps):
            what = pick.random()
            if what < 0.55:
                if not held:
                    all_held.append(held)
                held += [pick.choice(words) for _ in range(pick.randint(1, 4))]
            elif what < 0.75:
                held, read = [], 0
            elif what < 0.85:
                read = 0
            elif not kafka:
                path = pick.choice([LOG, LOG + ".1", "/var/log/b.log"])
            while read < len(held):
                lines = held[read: read + pick.randint(1, 3)]
                if kafka:
                    self.kafka(read, [line[:-1] for line in lines])
                else:
                    self.file(sum(map(len, held[:read])), b"".join(lines), path=path,
                              host="edge" if step >= upgrade else "")
                read += len(lines)
        return [b"".join(lines) for lines in all_held]

    def test_a_wrong_result_is_never_silent(self):
        def distinct(contents):
            """A file that is only the beginning of another cannot be told from it."""
            return sorted(c for c in set(contents) if not any(o != c and o.startswith(c) for o in contents))

        silent = 0
        for seed in range(400):
            with self.subTest(seed=seed):
                self.root, self.batches = pathlib.Path(self.dir.name) / str(seed), 0
                (self.root / "bkt").mkdir(parents=True)
                wanted = self.history(random.Random(seed), kafka=seed % 4 == 0)
                out = self.root / "out"
                with redirect_stdout(io.StringIO()), redirect_stderr(io.StringIO()):
                    status = tool.main(["--archive", str(self.root / "bkt"), "--out", str(out)])
                if status == 0:
                    silent += 1
                    found = [p.read_bytes() for p in out.rglob("*") if p.is_file()]
                    self.assertEqual(distinct(found), distinct(wanted))
        self.assertGreater(silent, 300)


if __name__ == "__main__":
    unittest.main()
