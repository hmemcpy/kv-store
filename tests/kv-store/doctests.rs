//! The byte types cannot bypass their checked constructors:
//! ```compile_fail
//! let key = kv_store::Key(vec![0].into());
//! ```
//! ```compile_fail
//! let value = kv_store::Value(vec![0].into());
//! ```
//! ```compile_fail
//! let request = kv_store::Command::Set { key: vec![0], value: vec![1] };
//! ```
//! A read lease or byte reservation cannot be forged or duplicated:
//! ```compile_fail
//! fn duplicate(reservation: kv_store::Reservation) -> kv_store::Reservation {
//!     reservation.clone()
//! }
//! ```
//! ```compile_fail
//! fn fabricate() -> kv_store::ReadLease { kv_store::ReadLease {} }
//! ```
