//! `vtop-node` leaves one line when it panics.

#[path = "../../vtop-cli/tests/support/panic_line.rs"]
mod support;
#[path = "../../../tests/tested_binary.rs"]
mod tested_binary;

#[test]
fn a_panic_of_vtop_node_ends_it_with_one_line() {
    let binary = tested_binary::tested_binary(env!("CARGO_BIN_EXE_vtop-node"));
    support::a_panic_ends_the_process_with_one_line(&binary);
}
