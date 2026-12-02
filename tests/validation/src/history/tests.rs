use super::*;

#[test]
fn failed_get_is_recorded_but_cannot_constrain_state() -> crate::Result<()> {
    let history = History::default();
    let call = history.begin(1, 1, Command::Get(b"k".to_vec()));
    history.finish(call, None)?;
    assert_eq!(
        history.events()?.first().ok_or("missing GET")?.outcome,
        Outcome::ReadFailed
    );
    assert!(history.check_key(1, b"k", Some(b"old"), Some(Some(b"old")), history.now_ns())?);
    assert!(!history.check_key(1, b"k", Some(b"old"), Some(None), history.now_ns())?);
    Ok(())
}

#[test]
fn only_unknown_set_can_first_take_effect_during_replay() -> crate::Result<()> {
    for (code, accepted) in [("OUTCOME_UNKNOWN", true), ("WRITES_UNAVAILABLE", false)] {
        let history = History::default();
        for (invoked_ns, completed_ns, command, outcome) in [
            (
                1,
                2,
                Command::Set(b"k".to_vec(), b"new".to_vec()),
                if accepted {
                    Outcome::Uncertain
                } else {
                    Outcome::Rejected(code.into())
                },
            ),
            (
                3,
                4,
                Command::Get(b"k".to_vec()),
                Outcome::Read(Some(b"old".to_vec())),
            ),
        ] {
            history
                .events
                .lock()
                .map_err(|_| "test history lock poisoned")?
                .push(Event {
                    tenant: 1,
                    connection: 1,
                    invoked_ns,
                    completed_ns,
                    command,
                    outcome,
                });
        }
        let expected_recovery = Some(Some(b"new".as_slice()));
        assert_eq!(
            history.check_key(1, b"k", Some(b"old"), expected_recovery, 5)?,
            accepted
        );
        assert!(!history.check_key(1, b"k", Some(b"old"), expected_recovery, 2)?);
        assert_eq!(
            history.events()?.first().ok_or("missing SET")?.completed_ns,
            2
        );
    }
    Ok(())
}
