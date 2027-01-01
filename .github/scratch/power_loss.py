#!/usr/bin/env python3
"""Cut the power under a range on a real file system.

dm-log-writes keeps every write to the device in the order in which a disk with
a volatile cache makes it safe: what no flush covered yet comes before the next
flush only. The range writes, and puts a mark into that log after each answer.
Then the disk is rebuilt as it was at many points of the log, each time without
some of the writes that no flush had covered. The file system is mounted (which
replays its journal), and the range is opened. It must have every record that
was acknowledged before that point.

FS, POINTS, APPENDS and EXPECT (`safe` or `lost`) come from the environment.
"""

import os
import random
import struct
import subprocess
import sys
import time

FS = os.environ["FS"]
POINTS = int(os.environ.get("POINTS", "1500"))
APPENDS = os.environ.get("APPENDS", "120")
EXPECT = os.environ.get("EXPECT", "safe")
BINARY = os.path.abspath("target/release/examples/power_loss_range")
SEED = int(os.environ.get("SEED", "596"))
WORK, MOUNT, OVER = "/mnt/work", "/mnt/range", "/mnt/over"
FLUSH, FUA, DISCARD, MARK = 1, 2, 4, 8
MKFS = {
    "ext4": ["mkfs.ext4", "-q", "-E", "nodiscard,lazy_itable_init=0,lazy_journal_init=0"],
    "ext4-writeback": ["mkfs.ext4", "-q", "-E", "nodiscard,lazy_itable_init=0,lazy_journal_init=0"],
    "overlay": ["mkfs.ext4", "-q", "-E", "nodiscard,lazy_itable_init=0,lazy_journal_init=0"],
    "xfs": ["mkfs.xfs", "-q", "-K"],
    "btrfs": ["mkfs.btrfs", "-q", "-K"],
}[FS]
OPTIONS = {"ext4-writeback": "data=writeback"}.get(FS, "defaults")


def sh(*args, **kwargs):
    return subprocess.run(args, check=True, text=True, stdout=subprocess.PIPE, **kwargs).stdout.strip()


def mount(device):
    """Mount and return where the range is."""
    extra = ["-o", OPTIONS] if os.path.exists(device) and device.startswith("/dev") else ["-o", "loop," + OPTIONS]
    sh("mount", *extra, device, MOUNT)
    if FS != "overlay":
        return f"{MOUNT}/r"
    for name in ("upper", "workdir"):
        os.makedirs(f"{MOUNT}/{name}", exist_ok=True)
    sh("mount", "-t", "overlay", "overlay", "-o",
       f"lowerdir={WORK}/lower,upperdir={MOUNT}/upper,workdir={MOUNT}/workdir", OVER)
    return f"{OVER}/r"


def unmount():
    if FS == "overlay":
        sh("umount", OVER)
    for _ in range(50):
        if subprocess.run(["umount", MOUNT], capture_output=True).returncode == 0:
            return
        time.sleep(0.1)
    sh("umount", MOUNT)


def entries(path):
    """(flags, sector in bytes, where the data is, its length, the mark's name)"""
    found = []
    with open(path, "rb") as log:
        magic, _version, count, size = struct.unpack("<QQQI", log.read(28))
        assert magic == 0x6A736677736872, hex(magic)
        at = size
        for _ in range(count):
            log.seek(at)
            sector, sectors, flags, length = struct.unpack("<QQQQ", log.read(32))
            name = log.read(length).decode() if flags & MARK else ""
            at += size
            bytes_ = 0 if flags & DISCARD else sectors * size
            found.append((flags, sector * size, at, bytes_, name))
            at += bytes_
    return found


def main():
    random.seed(SEED)
    for path in (WORK, MOUNT, OVER):
        os.makedirs(path, exist_ok=True)
    # Copies of a whole disk must cost nothing.
    sh("truncate", "-s", "20G", "/mnt/work.img")
    sh("mkfs.xfs", "-q", "-m", "reflink=1", "/mnt/work.img")
    sh("mount", "-o", "loop", "/mnt/work.img", WORK)
    os.makedirs(f"{WORK}/lower", exist_ok=True)
    sh("truncate", "-s", "400M", f"{WORK}/disk.img")
    sh("truncate", "-s", "8G", f"{WORK}/log.img")
    disk = sh("losetup", "--find", "--show", f"{WORK}/disk.img")
    log = sh("losetup", "--find", "--show", f"{WORK}/log.img")
    sectors = sh("blockdev", "--getsz", disk)
    sh("dmsetup", "create", "lw", "--table", f"0 {sectors} log-writes {disk} {log}")
    sh(*MKFS, "/dev/mapper/lw")
    where = mount("/dev/mapper/lw")
    os.mkdir(where)
    sh("sync", "-f", MOUNT)
    said = sh(BINARY, "write", where, APPENDS, "lw").splitlines()
    unmount()
    sh("dmsetup", "remove", "lw")
    sh("sync")

    # What is acknowledged once a mark is in the log: {offset: serial}.
    after, acked = {"begin": {}}, {}
    for line in said:
        what, *rest = line.split()
        if what == "ack":
            first, count, serial, name = int(rest[0]), int(rest[1]), int(rest[2]), rest[3]
            acked = {**acked, **{first + n: serial + n for n in range(count)}}
        else:
            to, name = int(rest[0]), rest[1]
            acked = {offset: held for offset, held in acked.items() if offset < to}
        after[name] = acked

    log = entries(f"{WORK}/log.img")
    begin = next(at for at, entry in enumerate(log) if entry[4] == "begin")
    end = next(at for at, entry in enumerate(log) if entry[4] == "end")
    print(f"{FS}: {len(said)} steps, {len(log)} entries, {end - begin} of them while the range wrote, "
          f"{sum(1 for e in log[begin:end] if e[0] & FLUSH)} flushes, {sum(1 for e in log[begin:end] if e[0] & FUA)} FUA")

    source = open(f"{WORK}/log.img", "rb")

    def apply(target, entry):
        flags, sector, at, length, _ = entry
        if flags & DISCARD or not length:
            return
        source.seek(at)
        target.seek(sector)
        target.write(source.read(length))

    sh("truncate", "-s", "400M", f"{WORK}/safe.img")
    points = list(range(begin, end + 1))
    marks = {at for at in points if log[at][0] & MARK}
    per_point = POINTS / len(points)
    held_back, expected = [], {}
    judged, lost, unmountable, dropped = 0, [], 0, 0
    with open(f"{WORK}/safe.img", "r+b", buffering=0) as safe:
        for at, entry in enumerate(log[: end + 1]):
            # All that came before a flush is on the disk with it.
            if entry[0] & FLUSH:
                for earlier in held_back:
                    apply(safe, earlier)
                held_back = []
                apply(safe, entry)
            elif entry[0] & FUA:
                apply(safe, entry)
            elif not entry[0] & MARK:
                held_back.append(entry)
            if at < begin:
                continue
            expected = after.get(entry[4], expected) if entry[4] else expected
            if at not in marks and random.random() > per_point:
                continue
            choices = [[]] if not held_back else [held_back, [e for e in held_back if random.random() < 0.5]]
            for kept in choices:
                sh("cp", "--reflink=always", f"{WORK}/safe.img", f"{WORK}/try.img")
                with open(f"{WORK}/try.img", "r+b") as tried:
                    for some in kept:
                        apply(tried, some)
                dropped += len(held_back) - len(kept)
                judged += 1
                try:
                    where = mount(f"{WORK}/try.img")
                except subprocess.CalledProcessError:
                    unmountable += 1
                    continue
                read = subprocess.run([BINARY, "read", where], text=True, capture_output=True)
                unmount()
                found = dict(map(int, line.split()) for line in read.stdout.splitlines())
                missing = [offset for offset, serial in expected.items() if found.get(offset) != serial]
                if read.returncode or missing:
                    lost.append(f"entry {at} ({len(kept)} of {len(held_back)} unflushed writes kept): "
                                f"{len(expected)} acknowledged, {len(found)} found, wrong {missing[:5]}, "
                                f"exit {read.returncode} {read.stderr.strip()[-300:]}")
    print(f"{FS}: {judged} power losses, {dropped} unflushed writes dropped, "
          f"{unmountable} disks did not mount, {len(lost)} lost or did not open")
    for line in lost[:12]:
        print("  " + line)
    assert judged > 300 and unmountable * 20 < judged, "too little was judged"
    sys.exit(0 if bool(lost) == (EXPECT == "lost") else 1)


main()
