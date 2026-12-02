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
