//! `vtopctl` binary entry point.

use clap::Parser;
use vtop_cli::commands::{dispatch, Cli};

#[tokio::main]
async fn main() {
    let cli = Cli::try_parse().unwrap_or_else(|e| vtop_cli::pq_tools::exit_on_usage(e));
    let code = dispatch(cli).await;
    std::process::exit(code);
}
