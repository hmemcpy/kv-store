#![forbid(unsafe_code)]

use std::collections::BTreeSet;

use kv_persistence_model::persistence::{
    Boundary, FixtureError, RecoveryError, Scenario, Violation, run_scenario,
};

#[test]
fn baseline_survives_every_boundary() -> Result<(), FixtureError> {
    let report = run_scenario(Scenario::Baseline)?;
    let mut outcomes = 0;
    for boundary in &report {
        assert!(!boundary.outcomes.is_empty(), "{}", boundary.name);
        for outcome in &boundary.outcomes {
            assert!(outcome.replay.is_ok(), "{}: {outcome:?}", boundary.name);
            assert!(
                outcome.violations.is_empty(),
                "{}: {outcome:?}",
                boundary.name
            );
            outcomes += 1;
        }
    }
    println!(
        "{} baseline boundaries, {outcomes} distinguishable outcomes",
        report.len()
    );
    Ok(())
}

fn at<'a>(report: &'a [Boundary], name: &str) -> Result<&'a Boundary, FixtureError> {
    report
        .iter()
        .find(|boundary| boundary.name == name)
        .ok_or(FixtureError)
}

#[test]
fn either_manifest_replays_identical_data_and_the_active_overwrite_wins() -> Result<(), FixtureError>
{
    let report = run_scenario(Scenario::Baseline)?;
    for (name, generations, write_id) in [
        (
            "rotation renamed, directory not synced",
            BTreeSet::from([1, 2]),
            2,
        ),
        ("rotation stable", BTreeSet::from([2]), 2),
        (
            "compaction renamed, directory not synced",
            BTreeSet::from([2, 3]),
            5,
        ),
        ("during obsolete deletion", BTreeSet::from([3]), 5),
    ] {
        let boundary = at(&report, name)?;
        assert_eq!(
            boundary
                .outcomes
                .iter()
                .filter_map(|outcome| outcome.generation)
                .collect::<BTreeSet<_>>(),
            generations
        );
        for outcome in &boundary.outcomes {
            let replay = outcome.replay.as_ref().map_err(|_| FixtureError)?;
            assert_eq!(replay.values.get(&(1, 1)).map(|w| w.id), Some(write_id));
            assert_eq!(replay.values.get(&(2, 1)).map(|w| w.id), Some(3));
            assert_eq!(replay.values.get(&(1, 2)), None);
            assert_eq!(replay.values.len(), 2);
        }
    }
    Ok(())
}

#[test]
fn unknown_write_may_be_replay_only_or_already_visible() -> Result<(), FixtureError> {
    let report = run_scenario(Scenario::Baseline)?;
    let replay_only = at(
        &report,
        "after sync / before publish (possibly replay-only)",
    )?;
    let visible = at(&report, "after publish (possibly visible without OK)")?;
    assert!(replay_only.visible.is_empty());
    assert_eq!(visible.visible.get(&(1, 1)).map(|w| w.id), Some(2));
    assert_eq!(replay_only.outcomes, visible.outcomes);
    for outcome in &replay_only.outcomes {
        assert_eq!(
            outcome.replay.as_ref().map_err(|_| FixtureError)?.values,
            visible.visible
        );
    }
    Ok(())
}

#[test]
fn unsynced_appends_include_every_byte_cut_and_only_complete_records_replay()
-> Result<(), FixtureError> {
    let report = run_scenario(Scenario::Baseline)?;
    for (name, expected) in [
        (
            "after append / before sync",
            (0..=12)
                .map(|len| {
                    (
                        match len / 4 {
                            0 => (None, false),
                            1 => (Some(1), false),
                            2 => (Some(2), false),
                            _ => (Some(2), true),
                        },
                        len % 4,
                    )
                })
                .collect::<BTreeSet<_>>(),
        ),
        (
            "partial append failed (unknown, never published)",
            (0..=6)
                .map(|len| ((Some(if len < 4 { 5 } else { 6 }), true), len % 4))
                .collect(),
        ),
    ] {
        let boundary = at(&report, name)?;
        let cuts = boundary
            .outcomes
            .iter()
            .map(|outcome| {
                let replay = outcome.replay.as_ref().map_err(|_| FixtureError)?;
                assert!(!replay.values.contains_key(&(1, 3)));
                Ok((
                    (
                        replay.values.get(&(1, 1)).map(|w| w.id),
                        replay.values.contains_key(&(2, 1)),
                    ),
                    replay.active_tail_bytes,
                ))
            })
            .collect::<Result<BTreeSet<_>, FixtureError>>()?;
        assert_eq!(cuts, expected);
    }
    Ok(())
}

#[test]
fn tail_repair_survives_a_second_crash_and_preserves_the_next_acknowledged_write()
-> Result<(), FixtureError> {
    let report = run_scenario(Scenario::Baseline)?;
    for (name, expected) in [
        ("restart with incomplete active tail", &[(None, 2)][..]),
        ("active tail truncated, not synced", &[(None, 0), (None, 2)]),
        ("restart after crash during unsynced repair", &[(None, 2)]),
        ("active tail repair synced, before append", &[(None, 0)]),
        (
            "append after tail repair, before sync",
            &[(None, 0), (None, 1), (None, 2), (None, 3), (Some(8), 0)],
        ),
        ("append after tail repair acknowledged", &[(Some(8), 0)]),
        ("restart after repaired append", &[(Some(8), 0)]),
    ] {
        let boundary = at(&report, name)?;
        assert_eq!(boundary.visible.get(&(1, 1)).map(|w| w.id), Some(6));
        let visible_new = matches!(
            name,
            "append after tail repair acknowledged" | "restart after repaired append"
        )
        .then_some(8);
        assert_eq!(
            boundary.visible.get(&(1, 4)).map(|w| w.id),
            visible_new,
            "{name}"
        );
        let actual = boundary
            .outcomes
            .iter()
            .map(|outcome| {
                assert_eq!(outcome.generation, Some(3));
                assert!(outcome.violations.is_empty(), "{name}: {outcome:?}");
                let replay = outcome.replay.as_ref().map_err(|_| FixtureError)?;
                assert_eq!(replay.values.get(&(1, 1)).map(|w| w.id), Some(6));
                assert_eq!(replay.values.get(&(2, 1)).map(|w| w.id), Some(3));
                assert!(
                    !replay.values.contains_key(&(1, 3)),
                    "torn SET must not reappear"
                );
                Ok((
                    replay.values.get(&(1, 4)).map(|w| w.id),
                    replay.active_tail_bytes,
                ))
            })
            .collect::<Result<BTreeSet<_>, FixtureError>>()?;
        assert_eq!(actual, expected.iter().copied().collect(), "{name}");
    }
    Ok(())
}

#[test]
fn unsynced_repair_can_mix_the_old_tail_with_the_new_append() -> Result<(), FixtureError> {
    let report = run_scenario(Scenario::AppendBeforeTailRepairIsDurable)?;
    let boundary = at(&report, "append after tail repair, before sync")?;
    let witness = boundary.outcomes.iter().find(|outcome| {
        outcome.violations.contains(&Violation::NotAnAcceptedPrefix)
            && outcome.replay.as_ref().is_ok_and(|replay| {
                replay.active_tail_bytes == 0
                    && replay
                        .values
                        .get(&(1, 4))
                        .is_some_and(|mixed| mixed.id == 7 && mixed.value == 50)
            })
    });
    assert!(
        witness.is_some(),
        "old [7, 1] plus new [4, 50] must show a mixed record"
    );
    println!(
        "AppendBeforeTailRepairIsDurable: [7, 1, 4, 50] is not an accepted record (NotAnAcceptedPrefix)"
    );
    Ok(())
}

#[test]
fn process_restart_syncs_complete_cached_records_before_serving_or_sealing()
-> Result<(), FixtureError> {
    let fixed = run_scenario(Scenario::ProcessRestart)?;
    let skipped = run_scenario(Scenario::ProcessRestartWithoutActiveSync)?;
    let ready = "process restart ready, no tail to trim";
    let renamed = "process restart rollover renamed, directory not synced";
    let sealed = "process restart rollover stable, before readiness";

    for (name, generations) in [
        (ready, &[1][..]),
        (renamed, &[1, 2][..]),
        (sealed, &[2][..]),
    ] {
        let boundary = at(&fixed, name)?;
        assert_eq!(
            boundary
                .outcomes
                .iter()
                .map(|o| o.generation)
                .collect::<BTreeSet<_>>(),
            generations.iter().copied().map(Some).collect(),
            "{name}"
        );
        assert_eq!(boundary.outcomes.len(), generations.len(), "{name}");
        for outcome in &boundary.outcomes {
            assert!(outcome.violations.is_empty(), "{name}: {outcome:?}");
            let replay = outcome.replay.as_ref().map_err(|_| FixtureError)?;
            assert_eq!(replay.active_tail_bytes, 0);
            assert_eq!(replay.values.get(&(1, 1)).map(|w| w.id), Some(2));
        }
    }

    let boundary = at(&skipped, ready)?;
    assert_eq!(boundary.visible.get(&(1, 1)).map(|w| w.id), Some(2));
    assert!(boundary.outcomes.iter().any(|o| {
        o.violations == [Violation::PublishedWriteLost(2)]
            && o.replay.as_ref().is_ok_and(|replay| {
                replay.active_tail_bytes == 0 && replay.values.get(&(1, 1)).map(|w| w.id) == Some(1)
            })
    }));
    for name in [renamed, sealed] {
        let boundary = at(&skipped, name)?;
        assert!(boundary.visible.is_empty(), "{name}: startup is not ready");
        assert!(
            boundary.outcomes.iter().any(|o| {
                o.generation == Some(2)
                    && o.replay == Err(RecoveryError::WrongSealedLength(1))
                    && o.violations == [Violation::CannotRecover]
            }),
            "{name}"
        );
    }
    println!(
        "ProcessRestartWithoutActiveSync: PublishedWriteLost(2) after readiness; WrongSealedLength(1) after rollover"
    );
    Ok(())
}

#[test]
fn bad_order_has_specific_counterexamples() -> Result<(), FixtureError> {
    use Scenario::*;
    use Violation::*;
    for (scenario, boundary, generation, violation, replay_error) in [
        (
            EarlyAcknowledgment,
            "after append / before sync",
            Some(1),
            AcknowledgedWriteLost(1),
            None,
        ),
        (
            EarlyPublication,
            "after append / before sync",
            Some(1),
            PublishedWriteLost(1),
            None,
        ),
        (
            AcknowledgeBeforePublication,
            "after sync / before publish (possibly replay-only)",
            Some(1),
            AcknowledgedBeforePublication(1),
            None,
        ),
        (
            UnsyncedRotationEntry,
            "rotation renamed, directory not synced",
            Some(2),
            CannotRecover,
            Some(RecoveryError::MissingSegment(2)),
        ),
        (
            UnsyncedManifestContents,
            "rotation renamed, directory not synced",
            None,
            CannotRecover,
            Some(RecoveryError::IncompleteManifest),
        ),
        (
            UnsyncedCompactionOutput,
            "compaction renamed, directory not synced",
            Some(3),
            CannotRecover,
            Some(RecoveryError::WrongSealedLength(3)),
        ),
        (
            WriteBeforeRotationIsDurable,
            "wrote to new active before durable rotation",
            Some(1),
            AcknowledgedWriteLost(5),
            None,
        ),
        (
            DeleteBeforeCompactionIsDurable,
            "deleted obsolete segment before durable compaction",
            Some(2),
            CannotRecover,
            Some(RecoveryError::MissingSegment(1)),
        ),
        (
            LogDefiniteRejection,
            "after sync / before publish (possibly replay-only)",
            Some(1),
            RejectedWriteReplayed(4),
            None,
        ),
        (
            LogDefiniteRejection,
            "after publish (possibly visible without OK)",
            Some(1),
            RejectedWritePublished(4),
            None,
        ),
    ] {
        let report = run_scenario(scenario)?;
        let witness = at(&report, boundary)?.outcomes.iter().find(|outcome| {
            outcome.generation == generation
                && outcome.violations.contains(&violation)
                && outcome.replay.as_ref().err().copied() == replay_error
        });
        assert!(
            witness.is_some(),
            "missing witness for {scenario:?}: {violation:?}"
        );
        println!(
            "{scenario:?}: {violation:?}, generation {generation:?}, recovery error {replay_error:?}"
        );
    }
    Ok(())
}
