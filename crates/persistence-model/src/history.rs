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
mod tests {
    use super::*;

    fn set(invoked: u64, completed: u64, value: &[u8], outcome: SetOutcome) -> Operation {
        Operation {
            invoked,
            completed,
            call: Call::Set {
                value: value.to_vec(),
                outcome,
            },
        }
    }

    fn get(invoked: u64, completed: u64, result: Option<&[u8]>) -> Operation {
        Operation {
            invoked,
            completed,
            call: Call::Get(result.map(<[u8]>::to_vec)),
        }
    }

    #[test]
    fn overlaps_require_backtracking_past_both_timestamp_orders() -> Result<(), HistoryError> {
        // Invocation-order and completion-order both put SET x before SET y.
        // Only y, GET y, x, GET x can explain these results.
        let mut ops = [
            set(0, 5, b"x", SetOutcome::Committed),
            set(1, 6, b"y", SetOutcome::Committed),
            get(2, 4, Some(b"y")),
            get(7, 8, Some(b"x")),
        ];
        assert!(check_history(None, &ops, Some(Some(b"x")))?);
        ops.reverse();
        assert!(check_history(None, &ops, None)?);
        ops[1] = get(7, 8, Some(b"y"));
        assert!(!check_history(None, &ops, Some(Some(b"x")))?);
        Ok(())
    }

    #[test]
    fn unknown_can_apply_or_drop_but_not_move_or_apply_twice() -> Result<(), HistoryError> {
        let unknown = set(0, 1, b"maybe", SetOutcome::Unknown);
        assert!(check_history(
            None,
            std::slice::from_ref(&unknown),
            Some(None)
        )?);
        assert!(check_history(
            None,
            std::slice::from_ref(&unknown),
            Some(Some(b"maybe"))
        )?);
        let ops = [
            unknown,
            get(2, 3, Some(b"maybe")),
            set(4, 5, b"later", SetOutcome::Committed),
        ];
        assert!(check_history(None, &ops, Some(Some(b"later")))?);
        assert!(!check_history(None, &ops, Some(Some(b"maybe")))?);
        assert!(!check_history(None, &ops, Some(None))?);
        Ok(())
    }

    #[test]
    fn replay_only_write_can_become_effective_after_its_unknown_wire_reply()
    -> Result<(), HistoryError> {
        let (invoked, unknown_reply, recovery) = (1, 2, 5);
        let read_old = get(3, 4, Some(b"old"));
        let initial = Some(b"old".as_slice());
        let recovered = Some(Some(b"new".as_slice()));
        let unknown_with_reply_deadline = set(invoked, unknown_reply, b"new", SetOutcome::Unknown);
        assert!(!check_history(
            initial,
            &[unknown_with_reply_deadline, read_old.clone()],
            recovered
        )?);
        let replay_only = set(invoked, recovery, b"new", SetOutcome::Unknown);
        assert!(check_history(
            initial,
            &[replay_only, read_old.clone()],
            recovered
        )?);
        for outcome in [SetOutcome::Rejected, SetOutcome::Committed] {
            let definite = set(invoked, unknown_reply, b"new", outcome);
            assert!(!check_history(
                initial,
                &[definite, read_old.clone()],
                recovered
            )?);
        }
        Ok(())
    }

    #[test]
    fn empty_is_present_and_rejection_cannot_supply_it() -> Result<(), HistoryError> {
        let ops = [set(0, 1, b"", SetOutcome::Rejected), get(2, 3, Some(b""))];
        assert!(!check_history(None, &ops, None)?);
        assert!(check_history(Some(b""), &ops, Some(Some(b"")))?);
        assert!(!check_history(Some(b""), &ops, Some(None))?);
        assert!(check_history(
            None,
            &[set(0, 1, b"", SetOutcome::Committed)],
            Some(Some(b""))
        )?);
        Ok(())
    }

    #[test]
    fn invalid_intervals_and_bounds_are_not_history_failures() {
        assert_eq!(
            check_history(None, &[get(2, 1, None)], None),
            Err(HistoryError::InvalidInterval { index: 0 })
        );
        let many: Vec<_> = (0..65).map(|i| get(i, i, None)).collect();
        assert_eq!(
            check_history(None, &many, None),
            Err(HistoryError::TooManyOperations { count: 65 })
        );
        assert_eq!(check_history(None, &many[..64], None), Ok(true));
        let hard: Vec<_> = (0..19)
            .map(|_| get(0, 0, None))
            .chain([get(1, 1, Some(b"impossible"))])
            .collect();
        assert_eq!(
            check_history(None, &hard, None),
            Err(HistoryError::SearchLimit)
        );
    }

    #[test]
    fn ties_overlap_but_strictly_later_writes_cannot_explain_a_read() {
        let ops = [
            get(0, 1, Some(b"x")),
            set(1, 2, b"x", SetOutcome::Committed),
        ];
        assert_eq!(check_history(None, &ops, None), Ok(true));
        let ops = [
            get(0, 1, Some(b"x")),
            set(2, 3, b"x", SetOutcome::Committed),
        ];
        assert_eq!(check_history(None, &ops, None), Ok(false));
    }
}
