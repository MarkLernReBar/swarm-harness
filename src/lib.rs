//! Run-scoped, ledger-backed coordination for batch agent workloads.
mod admission;
pub mod checks;
pub mod compare;
pub mod config;
mod decision;
pub mod engine;
mod inference;
pub mod ledger;
pub mod model;
pub mod plan;
pub mod report;
pub mod review;
mod state;
