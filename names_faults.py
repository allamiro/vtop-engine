"""Plant one fault in the change that follows renamed and rewritten spools: names_faults.py NAME."""
import sys
A = "crates/vtop-adapters/src/syslog_spool_source.rs"
FAULTS = {
    "page-not-compared": (A, "            discontinuity = continuity::check_tail(last_seen.as_ref(), &at_seen_tail);\n", ""),
    "renames-not-followed": (A, "        let Some(inode) = inode else {\n            return false;\n        };\n        let cursor = self.cursors.entry", "        let Some(inode) = inode.filter(|_| false) else {\n            return false;\n        };\n        let cursor = self.cursors.entry"),
    "goes-on-at-what-was-read": (A, "        let at = known.committed;\n", "        let at = known.tail.end;\n"),
    "old-path-not-looked-at": (A, "known.left(dev) && known.proves(&file)", "known.left(dev) | true && known.proves(&file)"),
    "not-proven": (A, "known.left(dev) && known.proves(&file)", "known.left(dev) && (known.proves(&file) | true)"),
    "highest-committed": (A, ".min_by_key(|known| known.committed)", ".max_by_key(|known| known.committed)"),
    "departed-forgotten": (A, "        self.departed.push_back(known);\n", "        let _ = known;\n"),
    "departed-unbounded": (A, "if self.departed.len() >= MAX_DEPARTED {", "if self.departed.len() >= MAX_DEPARTED && false {"),
    "came-back-as-it-left": (A, "if seen == inode && !cursor.handed_on => return false", "if seen == inode => return false"),
    "page-below-committed-is-enough": (A, ".filter(|tail| tail.end >= committed)?", ".filter(|tail| tail.end >= committed || true)?"),
    "window-to-rebuild-moved": (A, "let known = if rebuilt {", "let known = if rebuilt && false {"),
    "not-before-the-pass": (A, "            self.follow_rename(&path, md.as_ref().and_then(inode_of));\n", ""),
    "not-after-the-read": (A, "if start == 0 && self.follow_rename(path, seen.inode) {", "if false && self.follow_rename(path, seen.inode) {"),
    "not-after-a-failed-read": (A, "            if !self.follow_rename(path, seen.inode) {\n", "            {\n"),
    "handed-back-after-a-rewrite": (A, "            if !tail.fingerprint.matches_bytes(&bytes) {", "            if false && !tail.fingerprint.matches_bytes(&bytes) {"),
    "committed-point-after-a-rewrite": (A, "tails: &tail.iter().collect::<Vec<_>>(),", "tails: &tail.iter().take(0).collect::<Vec<_>>(),"),
    "seed-not-cleared-by-a-read": (A, "        cursor.unproven = None;\n        if at_end", "        if at_end"),
    "holders-of-an-earlier-pass": (A, "        let mut unchanged: Vec<Waiting> = Vec::new();\n        self.holders = None;\n", "        let mut unchanged: Vec<Waiting> = Vec::new();\n"),
}
if len(sys.argv) < 2:
    print("\n".join(FAULTS)); sys.exit()
path, old, new = FAULTS[sys.argv[1]]
text = open(path, encoding="utf-8").read()
assert text.count(old) == 1, (sys.argv[1], text.count(old))
open(path, "w", encoding="utf-8").write(text.replace(old, new))
