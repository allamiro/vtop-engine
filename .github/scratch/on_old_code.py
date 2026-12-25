"""Scratch: the new tests on code without the fix. argv[1]: the checkout with
the fix. The old code gets the hooks the tests need, and nothing else."""
import re, shutil, sys
new = sys.argv[1]
T = "crates/vtop-cli/src/engine/tests/source_matrix"
FS = "crates/vtop-adapters/src/file_source.rs"
CO = "crates/vtop-adapters/src/continuity.rs"
def edit(path, pairs):
    s = open(path).read()
    for a, b in pairs:
        assert s.count(a) == 1, (path, s.count(a), a)
        s = s.replace(a, b)
    open(path, "w").write(s)
shutil.copy(f"{new}/{T}.rs", f"{T}.rs")
s = open(f"{new}/{T}/owed.rs").read()
s = s.replace("use crate::engine::owed::reach;\nuse vtop_adapters::lost_range::Reached;\n", "")
# Without the helper and the tests that ask the new list.
i = s.index("/// A range whose batch could not be recorded, in a file that was renamed.\n")
s = s[:i] + s[s.index("\n}\n", i) + 3:].lstrip("\n")
parts = re.split(r"(?=\n(?:///[^\n]*\n)*#\[tokio::test\]\n)", s)
kept = [p for p in parts if not re.search(r"\.owed\b|ranges_owed|report_owed|\.resume\b|\breach\(", p) or "#[tokio::test]" not in p]
kept = [p for p in kept if not re.fullmatch(r"\s*(///[^\n]*\s*)+", p)]
print("not run on old code:", [re.search(r"async fn (\w+)", p)[1] for p in parts if p not in kept and "async fn" in p])
import os
os.makedirs(T, exist_ok=True)
text = "".join(kept)
# Pruned, the range is archived only by the new rule of what a prune keeps.
i = text.index("async fn a_range_that_was_read_again_and_committed_is_retired"); j = text.index("\n}\n", i)
assert text[i:j].count("for prune in [false, true] {") == 1
text = text[:i] + text[i:j].replace("for prune in [false, true] {", "for prune in [false] {") + text[j:]
open(f"{T}/owed.rs", "w").write(text)
# Nothing the old code does not have, and no helper that went with a test.
for word in ("ranges_owed", ".owed", "report_owed", ".resume", "reach("):
    assert word not in text, word
matrix = open(f"{T}.rs").read() + open("crates/vtop-cli/src/engine.rs").read()
for name in set(re.findall(r"(?<![\w.:!])([a-z_]{4,})\(", text)):
    assert re.search(rf"fn {name}\b", text + matrix), name
edit(FS, [("    #[cfg(test)]\n    fn with_hold_limits(", '''    pub fn hold_at_most(&mut self, files: usize) {
        self.max_held = files;
        self.held.clear();
    }

    pub fn fail_rereads(&mut self, reads: usize, hold_for: Duration) {
        self.failing_rereads = reads;
        self.hold_for = hold_for;
    }

    #[cfg(test)]
    fn with_hold_limits('''),
 ("    max_held: usize,\n", "    max_held: usize,\n    failing_rereads: usize,\n"),
 ("            max_held: rotated::MAX_HELD_FILES,\n", "            max_held: rotated::MAX_HELD_FILES,\n            failing_rereads: 0,\n"),
 ("            PassOutcome::Rotated(Ok(slice)) => Ok(", '''            PassOutcome::Rotated(Ok(_)) if self.failing_rereads > 0 => {
                self.failing_rereads -= 1;
                let error = VtopError::Io(std::io::Error::other("Input/output error"));
                Err(self.rotated_read_failed(path, error))
            }
            PassOutcome::Rotated(Ok(slice)) => Ok('''),
 ("#[cfg(all(test, unix))]\nmod pass_as_it_was;", "#[cfg(all(test, unix))]\nmod lost_tests;\n#[cfg(all(test, unix))]\nmod pass_as_it_was;")])
n = open(f"{new}/{CO}").read()
faults = n[n.index("/// Makes the looks at a file fail"):n.index("/// What a file must be shown to be")]
edit(CO, [
 ("    let metadata = file.metadata().ok()?;\n    let mut head", "    let metadata = file.metadata().ok()?;\n    #[cfg(test)]\n    faults::check(inode_of(&metadata).unwrap_or_default()).ok()?;\n    let mut head"),
 ("/// What a file must be shown to be", faults + "/// What a file must be shown to be"),
 ("pub fn proves(file: &std::fs::File, identity: &Identity<'_>) -> bool {\n", "pub fn proves(file: &std::fs::File, identity: &Identity<'_>) -> bool {\n    #[cfg(test)]\n    if faults::check(identity.inode).is_err() {\n        return false;\n    }\n")])
shutil.copy(f"{new}/crates/vtop-adapters/src/file_source/follow_tests.rs", "crates/vtop-adapters/src/file_source/follow_tests.rs")
open("crates/vtop-adapters/src/file_source/lost_tests.rs", "w").write('''
use super::follow_tests::{inode_at, Run, MODES};
use super::*;
use crate::continuity::faults::Away;

#[tokio::test]
async fn an_io_error_at_the_hand_back_does_not_give_the_range_up() {
    let mut wrong = Vec::new();
    for (mode, whole) in MODES {
        let mut run = Run::new(whole, &["app.log"]);
        let at = run.at("app.log");
        std::fs::write(&at, "one\\ntwo\\n").unwrap();
        run.pass().await;
        let start = run.reads[0].progress_start.clone();
        let away = Away::new(inode_at(&at));
        let said = run.fs.replay_from_marker(&start).await.unwrap_err();
        drop(away);
        std::fs::rename(&at, run.at("elsewhere")).unwrap();
        std::fs::remove_file(run.at("elsewhere")).unwrap();
        let again = run.fs.replay_from_marker(&start).await;
        wrong.push(format!("{mode}: said {said}; and when the disk answers again: {again:?}"));
    }
    panic!("{}", wrong.join("\\n"));
}
''')
