"""The tests on the engine before the change: without those that only ask for what
it does not have, and without the lines that read its new fields."""
import re
p = "crates/vtop-cli/src/engine/tests/source_matrix/owed.rs"
s = open(p).read()
for name in ["no_row_waits_to_be_closed_with_delete_after_commit", "a_ledger_that_hangs_is_asked_once_for_the_rows_to_close",
             "rows_to_close_take_turns_when_a_pass_has_no_time_for_all", "a_row_that_another_engine_claimed_is_not_closed",
             "the_row_of_a_recognised_copy_is_closed_after_a_commit_that_was_a_copy"]:
    s, n = re.subn(r"#\[tokio::test\]\nasync fn " + name + r"\(\) \{\n.*?\n\}\n", "", s, flags=re.S)
    assert n == 1, name
s, n = re.subn(r"\n *assert_eq!\(rig\.engine\(\)\.owed\.to_close\(\), [^;]*;", "", s)
assert n == 2, n
for old, new in [("rig.engine().owed.gone_for = Duration::ZERO;", "continue;"),
                 ("let left = rig.engine().owed.to_close();", "let left = usize::from(waits);")]:
    assert s.count(old) == 1, old
    s = s.replace(old, new)
assert "to_close" not in s
open(p, "w").write(s)
