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
fn replay_only_write_can_become_effective_after_its_unknown_wire_reply() -> Result<(), HistoryError>
{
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
