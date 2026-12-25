"""Scratch only: a test for each case of the copy test, which prints the rows it ends with.
With "slow", the change of a failing batch is made late, to show what an open gate does."""
import sys
def r(p, a, b):
    s = open(p).read(); assert s.count(a) == 1, (s.count(a), a); open(p, "w").write(s.replace(a, b))
E = "crates/vtop-cli/src/engine.rs"; M = "crates/vtop-cli/src/engine/tests/source_matrix.rs"
if "slow" in sys.argv:
    r(M, "            change();\n            gate.add_permits(1_000_000);\n", "            tokio::time::sleep(Duration::from_millis(500)).await;\n            change();\n            gate.add_permits(1_000_000);\n")
    if "old" in sys.argv:
        r(M, "        // The gate of an earlier call is open, and the first one counts.\n        self.store.gates.lock().unwrap().clear();\n        for _", "        for _")
    sys.exit()
CASES = "Healthy BeforeTheReRead AndTheCopyFails AfterTheReRead AfterAReReadFromAbove OverOtherLines OverTheSameLines WithoutARow Superseded".split()
r(E, "        let bytes: i128 = copy.iter().map(|range| range.2 - range.1).sum();\n", """        for row in &rows {
            println!("{case}: {} {}..{} {} created {}", row.source_name.rsplit('/').next().unwrap(),
                start_position(&row.progress_start), end_position(&row.progress_end), row.state, row.created_at);
        }
        println!("{case}: refused {}", refused_so_far(&tenant));
        let bytes: i128 = copy.iter().map(|range| range.2 - range.1).sum();
""")
tests = "".join(f"""
        #[tokio::test]
        async fn one_{w}_{c.lower()}() {{
            super::a_copy_over_a_lost_range(None, {w}, super::Copied::{c}).await.unwrap();
        }}
""" for w in ("true", "false") for c in CASES)
r(E, "        #[tokio::test]\n        async fn lines_on_sqlite() {\n", tests + "\n        #[tokio::test]\n        async fn lines_on_sqlite() {\n")
