#![forbid(unsafe_code)]
//! Real loopback client and subprocess controls shared by validation and experiments.

mod client;
mod history;
mod process;
pub mod v1_fixture;

pub use client::{Client, Command, Reply};
pub use history::{Call, Event, History, Outcome};
pub use process::{ControlEvent, Controls, Server, TestDir};

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
