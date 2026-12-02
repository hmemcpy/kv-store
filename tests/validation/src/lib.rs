#![forbid(unsafe_code)]
//! Real loopback client, subprocess helpers, and histories for regression checks.

mod history;
pub mod log_fixture;
mod process;

pub use history::{Call, Event, History, Outcome};
pub use kv_client::{Client, Command, Reply};
pub use process::{Server, TestDir};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
