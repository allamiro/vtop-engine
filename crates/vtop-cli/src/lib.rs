//! # vtop-cli
//!
//! The VTOP Engine runtime and the `vtopctl` command-line interface. The engine
//! logic lives in [`engine`] so it can be exercised directly by integration
//! tests; [`commands`] wires it to the CLI.

mod accept_lost;
mod archive_check;
mod archive_place;
pub mod audit;
mod batch_list;
mod bucket_versioning;
pub mod commands;
mod compare_voters;
#[cfg(test)]
mod config_corpus;
pub mod coverage;
pub mod engine;
mod failed_ranges;
pub mod failpoints;
mod meta_backup;
pub mod meta_tools;
pub mod metrics_server;
pub mod node_tools;
pub mod object_lock;
pub mod otel;
mod rebuild;
mod receipts;
mod repair_check;
pub mod report;
pub mod row_stamps;
mod same_bytes;
pub mod scrub;
pub mod segment_compare;
pub mod segment_tools;
mod spans;
pub mod testkit;
pub mod tier_tools;
mod verification_mode;

pub use engine::{BatchOutcome, Engine, Pipeline, RecoverySummary};
