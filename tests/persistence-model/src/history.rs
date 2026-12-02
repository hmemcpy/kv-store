use std::collections::HashSet;
use std::fmt;

pub const MAX_HISTORY_OPERATIONS: usize = 64;
const MAX_SEARCH_STATES: usize = 250_000;

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Operation {
    pub invoked: u64,
    /// Actual completion for definite operations; possible-effect deadline for
    /// an unknown SET. Record its wire reply separately if the two differ.
    pub completed: u64,
    pub call: Call,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Call {
    Get(Option<Vec<u8>>),
    Set { value: Vec<u8>, outcome: SetOutcome },
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum SetOutcome {
    Committed,
    Rejected,
    Unknown,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum HistoryError {
    InvalidInterval { index: usize },
    TooManyOperations { count: usize },
    SearchLimit,
}

impl fmt::Display for HistoryError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidInterval { index } => {
                write!(f, "operation {index} completes before invocation")
            }
            Self::TooManyOperations { count } => {
                write!(
                    f,
                    "history has {count} operations (limit {MAX_HISTORY_OPERATIONS})"
                )
            }
            Self::SearchLimit => write!(f, "history exceeded {MAX_SEARCH_STATES} search states"),
        }
    }
}

impl std::error::Error for HistoryError {}

/// Check one tenant/key, in any input order. Strictly earlier completion imposes
/// precedence; equal timestamps overlap. Give events unique sequence numbers if
/// their order is known. If an unknown SET took effect, it did so within the
/// supplied interval. A SET that can first take effect during replay must use
/// the recovery boundary as its deadline, not the earlier unknown reply. If
/// checking only live effects, use a known drain or the end of observation for
/// a call still pending. A reply timeout does not cancel an accepted write.
///
/// `recovered`: `None` leaves the final state unconstrained; `Some(None)`
/// requires absence; `Some(Some(value))` requires that exact value. Recovery is
/// a final observation after all these intervals. `Ok(false)` is conclusive;
/// an error means malformed input or a bound prevented a decision.
pub fn check_history<'a>(
    initial: Option<&'a [u8]>,
    operations: &'a [Operation],
    recovered: Option<Option<&'a [u8]>>,
) -> Result<bool, HistoryError> {
    if operations.len() > MAX_HISTORY_OPERATIONS {
        return Err(HistoryError::TooManyOperations {
            count: operations.len(),
        });
    }
    let mut choices = Vec::with_capacity(operations.len());
    for (index, op) in operations.iter().enumerate() {
        if op.invoked > op.completed {
            return Err(HistoryError::InvalidInterval { index });
        }
        let predecessors = operations.iter().enumerate().fold(0, |mask, (i, other)| {
            if other.completed < op.invoked {
                mask | (1 << i)
            } else {
                mask
            }
        });
        choices.push((1 << index, predecessors, &op.call));
    }
    let remaining = choices.iter().fold(0, |mask, (bit, _, _)| mask | bit);
    Search {
        choices: &choices,
        recovered,
        seen: HashSet::new(),
    }
    .visit(remaining, initial)
}

struct Search<'a, 'b> {
    choices: &'b [(u64, u64, &'a Call)],
    recovered: Option<Option<&'a [u8]>>,
    seen: HashSet<(u64, Option<&'a [u8]>)>,
}

impl<'a> Search<'a, '_> {
    fn visit(&mut self, remaining: u64, value: Option<&'a [u8]>) -> Result<bool, HistoryError> {
        if remaining == 0 {
            return Ok(self
                .recovered
                .is_none_or(|final_value| final_value == value));
        }
        if !self.seen.insert((remaining, value)) {
            return Ok(false);
        }
        if self.seen.len() > MAX_SEARCH_STATES {
            return Err(HistoryError::SearchLimit);
        }
        for &(bit, predecessors, call) in self.choices {
            if remaining & bit == 0 || remaining & predecessors != 0 {
                continue;
            }
            let next = remaining ^ bit;
            match call {
                Call::Get(result) if result.as_deref() != value => continue,
                Call::Set {
                    value: written,
                    outcome: SetOutcome::Committed,
                } => {
                    if self.visit(next, Some(written))? {
                        return Ok(true);
                    }
                    continue;
                }
                Call::Set {
                    value: written,
                    outcome: SetOutcome::Unknown,
                } => {
                    if self.visit(next, Some(written))? {
                        return Ok(true);
                    }
                }
                Call::Get(_)
                | Call::Set {
                    outcome: SetOutcome::Rejected,
                    ..
                } => {}
            }
            if self.visit(next, value)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

#[cfg(test)]
mod tests;
