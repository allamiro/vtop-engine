//! `vtopctl` binary entry point.

use clap::Parser;
use vtop_cli::commands::{dispatch, Cli};

fn main() {
    // Before the runtime, whose own start can panic.
    vtop_observe::panics::install();
    run();
}

#[tokio::main]
async fn run() {
    let cli = Cli::parse();
    let code = dispatch(cli).await;
    std::process::exit(code);
}
