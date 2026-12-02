#![forbid(unsafe_code)]
//! Real loopback client and subprocess controls shared by validation and experiments.

mod history;
mod process;
pub mod v1_fixture;

pub use history::{Call, Event, History, Outcome};
pub use kv_client::{Client, Command, Reply};
pub use process::{ControlEvent, Controls, Server, TestDir};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
