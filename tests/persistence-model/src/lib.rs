#![forbid(unsafe_code)]
//! Independent checks for storage ordering and single-key operation histories.

mod history;
#[allow(clippy::unwrap_used)]
pub mod persistence;

pub use history::{
    Call, HistoryError, MAX_HISTORY_OPERATIONS, Operation, SetOutcome, check_history,
};
