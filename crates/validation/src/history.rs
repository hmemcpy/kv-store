use crate::{Client, Command, Reply};
use kv_persistence_model::{Call as ModelCall, Operation, SetOutcome, check_history};
use std::io;
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Outcome {
    Read(Option<Vec<u8>>),
    Committed,
    Rejected(String),
    Uncertain,
    ReadFailed,
}

#[derive(Clone, Debug)]
pub struct Event {
    pub tenant: u64,
    pub connection: u64,
    pub invoked_ns: u128,
    /// Wire reply, or the time the caller observed timeout/disconnection.
    pub completed_ns: u128,
    pub command: Command,
    pub outcome: Outcome,
}

pub struct Call {
    invoked_ns: u128,
    tenant: u64,
    connection: u64,
    command: Command,
}

#[derive(Clone)]
pub struct History {
    origin: Instant,
    events: Arc<Mutex<Vec<Event>>>,
}

impl Default for History {
    fn default() -> Self {
        Self {
            origin: Instant::now(),
            events: Arc::default(),
        }
    }
}

impl History {
    pub fn now_ns(&self) -> u128 {
        self.origin.elapsed().as_nanos()
    }

    pub fn begin(&self, tenant: u64, connection: u64, command: Command) -> Call {
        Call {
            invoked_ns: self.now_ns(),
            tenant,
            connection,
            command,
        }
    }

    pub fn finish(&self, call: Call, reply: Option<&Reply>) -> io::Result<()> {
        let completed_ns = self.now_ns();
        let outcome = match (&call.command, reply) {
            (Command::Get(_), Some(Reply::Bulk(value))) => Outcome::Read(value.clone()),
            (Command::Get(_), _) => Outcome::ReadFailed,
            (Command::Set(..), Some(Reply::Ok)) => Outcome::Committed,
            (Command::Set(..), Some(Reply::Error(error))) => {
                match error.split_ascii_whitespace().nth(1) {
                    Some(
                        "INVALID_REQUEST" | "TOO_LARGE" | "QUOTA_EXCEEDED" | "BUSY" | "DISK_LIMIT"
                        | "WRITES_UNAVAILABLE",
                    ) => Outcome::Rejected(error.clone()),
                    _ => Outcome::Uncertain,
                }
            }
            (Command::Set(..), _) => Outcome::Uncertain,
        };
        self.events
            .lock()
            .map_err(|_| io::Error::other("history lock poisoned"))?
            .push(Event {
                tenant: call.tenant,
                connection: call.connection,
                invoked_ns: call.invoked_ns,
                completed_ns,
                command: call.command,
                outcome,
            });
        Ok(())
    }

    pub fn request(
        &self,
        client: &mut Client,
        tenant: u64,
        connection: u64,
        command: Command,
    ) -> io::Result<Reply> {
        let call = self.begin(tenant, connection, command);
        let reply = client.request(&call.command);
        self.finish(call, reply.as_ref().ok())?;
        reply
    }

    /// Returns completed calls in recording order, not in assumed execution order.
    pub fn events(&self) -> io::Result<Vec<Event>> {
        Ok(self
            .events
            .lock()
            .map_err(|_| io::Error::other("history lock poisoned"))?
            .clone())
    }

    /// Check completed calls on one tenant/key up to the supplied recovery or
    /// observation boundary. Only unknown SETs use `unknown_until_ns`; their
    /// wire completion remains unchanged in `events`. The caller must finish
    /// recording outstanding calls before invoking this method. Failed reads
    /// remain in `events` but cannot constrain a value or mutate state.
    pub fn check_key(
        &self,
        tenant: u64,
        key: &[u8],
        initial: Option<&[u8]>,
        recovered: Option<Option<&[u8]>>,
        unknown_until_ns: u128,
    ) -> crate::Result<bool> {
        let mut operations = Vec::new();
        for event in self.events()?.into_iter().filter(|event| {
            event.tenant == tenant
                && match &event.command {
                    Command::Get(k) | Command::Set(k, _) => k == key,
                }
        }) {
            let call = match (event.command, event.outcome) {
                (Command::Get(_), Outcome::Read(value)) => ModelCall::Get(value),
                (Command::Get(_), Outcome::ReadFailed) => continue,
                (Command::Set(_, value), outcome) => ModelCall::Set {
                    value,
                    outcome: match outcome {
                        Outcome::Committed => SetOutcome::Committed,
                        Outcome::Rejected(_) => SetOutcome::Rejected,
                        Outcome::Uncertain => SetOutcome::Unknown,
                        _ => return Err("invalid SET history outcome".into()),
                    },
                },
                _ => return Err("invalid GET history outcome".into()),
            };
            let completed = if matches!(
                call,
                ModelCall::Set {
                    outcome: SetOutcome::Unknown,
                    ..
                }
            ) {
                if unknown_until_ns < event.completed_ns {
                    return Err("unknown SET deadline precedes observed completion".into());
                }
                unknown_until_ns
            } else {
                event.completed_ns
            };
            operations.push(Operation {
                invoked: event.invoked_ns.try_into()?,
                completed: completed.try_into()?,
                call,
            });
        }
        Ok(check_history(initial, &operations, recovered)?)
    }
}

#[cfg(test)]
mod tests;
