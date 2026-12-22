//! The log lines about records a leader inherited (#727), as the binary writes
//! them: the alert "Promotion boundary stuck" sends an operator to them.

use super::stream_wait_tests::capture_logs;
use super::*;
use crate::wedged_range::{node_id, range};

fn wait(a_return_can_end_it: bool) -> InheritedNews {
    InheritedNews::Waiting(InheritedWait {
        fencing_epoch: 3,
        offset: 8,
        mark: 7,
        inherited_epoch: Some(1),
        rival: Some(Rival {
            epoch: 2,
            holder: Some(node_id(1)),
            history_rules_out: a_return_can_end_it,
        }),
        reads_wait: true,
        a_return_can_end_it,
    })
}

/// An operator does what the line says. It sends them to start a node only
/// where that can end the wait, and always names what does.
#[test]
fn the_warning_promises_a_nodes_return_only_where_it_can_end_the_wait() {
    const RETURN: &str = "So does the return of rival_node, if it wrote nothing there, unless \
                          this line then names another node.";
    const NO_RETURN: &str = "Nothing else does, the return of a node included.";
    for (can, said, not_said) in [(true, RETURN, NO_RETURN), (false, NO_RETURN, RETURN)] {
        let ((), logs) = capture_logs(|| report_inherited(&range(), wait(can)));
        let line: serde_json::Value = serde_json::from_str(logs.trim()).expect(&logs);
        assert_eq!(line["level"], "WARN", "{logs}");
        for part in [
            "Any new record on this range ends the wait.",
            "No record is lost.",
            "produce one record to it",
            said,
            node_id(1).to_string().as_str(),
        ] {
            assert!(logs.contains(part), "{part:?} is not in {logs}");
        }
        assert!(!logs.contains(not_said), "{logs}");
    }
}

/// And one line when it is over.
#[test]
fn the_end_of_a_wait_is_logged() {
    let settled = InheritedNews::Settled {
        fencing_epoch: 3,
        mark: 8,
    };
    let ((), logs) = capture_logs(|| report_inherited(&range(), settled));
    let line: serde_json::Value = serde_json::from_str(logs.trim()).expect(&logs);
    assert_eq!(line["level"], "INFO", "{logs}");
    assert!(
        logs.contains("reads go on to the end of the log again"),
        "{logs}"
    );
}
