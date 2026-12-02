#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used)]

use kv_persistence_model::persistence::{Boundary, Scenario, Violation, run_scenario};
use std::collections::BTreeSet;

fn at<'a>(report: &'a [Boundary], name: &str) -> &'a Boundary {
    report
        .iter()
        .find(|boundary| boundary.name == name)
        .unwrap()
}

#[test]
fn baseline_survives_every_boundary() {
    let report = run_scenario(Scenario::Baseline);
    let mut outcomes = 0;
    for boundary in &report {
        assert!(!boundary.outcomes.is_empty(), "{}", boundary.name);
        for outcome in &boundary.outcomes {
            assert!(outcome.replay.is_some(), "{}: {outcome:?}", boundary.name);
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
}

#[test]
fn unknown_write_may_be_replay_only_or_already_visible() {
    let report = run_scenario(Scenario::Baseline);
    let replay_only = at(&report, "after sync / before publish");
    let visible = at(&report, "after publish / before OK");
    assert!(replay_only.visible.is_empty());
    assert_eq!(visible.visible.get(&(1, 1)).map(|w| w.id), Some(2));
    assert_eq!(visible.visible.get(&(2, 1)).map(|w| w.id), Some(3));
    assert_eq!(visible.visible.len(), 2);
    assert_eq!(replay_only.outcomes, visible.outcomes);
    for outcome in &replay_only.outcomes {
        assert_eq!(outcome.replay.as_ref().unwrap().values, visible.visible);
    }
}

#[test]
fn unsynced_appends_include_every_byte_cut_and_only_complete_records_replay() {
    let report = run_scenario(Scenario::Baseline);
    for (name, expected) in [
        (
            "after append / before sync",
            (0..=12)
                .map(|len| {
                    (
                        (
                            match len / 4 {
                                0 => None,
                                1 => Some(1),
                                _ => Some(2),
                            },
                            len >= 12,
                        ),
                        len % 4,
                    )
                })
                .collect::<BTreeSet<_>>(),
        ),
        (
            "partial append failed",
            (0..=6)
                .map(|len| ((Some(if len < 4 { 2 } else { 5 }), true), len % 4))
                .collect(),
        ),
    ] {
        let cuts = at(&report, name)
            .outcomes
            .iter()
            .map(|outcome| {
                let replay = outcome.replay.as_ref().unwrap();
                assert!(!replay.values.contains_key(&(1, 3)));
                (
                    (
                        replay.values.get(&(1, 1)).map(|w| w.id),
                        replay.values.contains_key(&(2, 1)),
                    ),
                    replay.tail_bytes,
                )
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(cuts, expected, "{name}");
    }
}

#[test]
fn tail_repair_survives_a_second_crash_and_preserves_the_next_acknowledged_write() {
    let report = run_scenario(Scenario::Baseline);
    for (name, expected) in [
        ("restart with incomplete tail", &[(None, 2)][..]),
        ("tail truncated, not synced", &[(None, 0), (None, 2)]),
        ("restart after crash during unsynced repair", &[(None, 2)]),
        ("tail repair synced, before append", &[(None, 0)]),
        (
            "append after tail repair, before sync",
            &[(None, 0), (None, 1), (None, 2), (None, 3), (Some(7), 0)],
        ),
        ("append after tail repair acknowledged", &[(Some(7), 0)]),
        ("restart after repaired append", &[(Some(7), 0)]),
    ] {
        let boundary = at(&report, name);
        assert_eq!(boundary.visible.get(&(1, 1)).map(|w| w.id), Some(5));
        let actual = boundary
            .outcomes
            .iter()
            .map(|outcome| {
                assert!(outcome.violations.is_empty(), "{name}: {outcome:?}");
                let replay = outcome.replay.as_ref().unwrap();
                assert_eq!(replay.values.get(&(1, 1)).map(|w| w.id), Some(5));
                assert_eq!(replay.values.get(&(2, 1)).map(|w| w.id), Some(3));
                assert!(!replay.values.contains_key(&(1, 3)));
                (replay.values.get(&(1, 4)).map(|w| w.id), replay.tail_bytes)
            })
            .collect::<BTreeSet<_>>();
        assert_eq!(actual, expected.iter().copied().collect(), "{name}");
    }
}

#[test]
fn unsynced_repair_can_mix_the_old_tail_with_the_new_append() {
    let report = run_scenario(Scenario::AppendBeforeTailRepairIsDurable);
    assert!(
        at(&report, "append after tail repair, before sync")
            .outcomes
            .iter()
            .any(|outcome| {
                outcome.violations.contains(&Violation::NotAnAcceptedPrefix)
                    && outcome.replay.as_ref().is_some_and(|replay| {
                        replay.tail_bytes == 0
                            && replay
                                .values
                                .get(&(1, 4))
                                .is_some_and(|w| w.id == 6 && w.value == 50)
                    })
            }),
        "old [6, 1] plus new [4, 50] must show a mixed record"
    );
}

#[test]
fn process_restart_syncs_complete_cached_records_before_serving() {
    let fixed = run_scenario(Scenario::ProcessRestart);
    let skipped = run_scenario(Scenario::ProcessRestartWithoutSync);
    let ready = "process restart ready, no tail to trim";
    let boundary = at(&fixed, ready);
    assert_eq!(boundary.outcomes.len(), 1);
    for outcome in &boundary.outcomes {
        assert!(outcome.violations.is_empty());
        assert_eq!(
            outcome
                .replay
                .as_ref()
                .unwrap()
                .values
                .get(&(1, 1))
                .map(|w| w.id),
            Some(2)
        );
    }
    let boundary = at(&skipped, ready);
    assert_eq!(boundary.visible.get(&(1, 1)).map(|w| w.id), Some(2));
    assert!(boundary.outcomes.iter().any(|outcome| {
        outcome.violations == [Violation::PublishedWriteLost(2)]
            && outcome.replay.as_ref().is_some_and(|replay| {
                replay.tail_bytes == 0 && replay.values.get(&(1, 1)).map(|w| w.id) == Some(1)
            })
    }));
}

#[test]
fn bad_order_has_specific_counterexamples() {
    use Scenario::*;
    use Violation::*;
    for (scenario, boundary, violation) in [
        (
            EarlyAcknowledgment,
            "after append / before sync",
            AcknowledgedWriteLost(1),
        ),
        (
            EarlyPublication,
            "after append / before sync",
            PublishedWriteLost(1),
        ),
        (
            AcknowledgeBeforePublication,
            "after sync / before publish",
            AcknowledgedBeforePublication(1),
        ),
        (UnsyncedLogName, "after OK", MissingLog),
        (
            LogDefiniteRejection,
            "after sync / before publish",
            RejectedWriteReplayed(4),
        ),
        (
            LogDefiniteRejection,
            "after publish / before OK",
            RejectedWritePublished(4),
        ),
    ] {
        let report = run_scenario(scenario);
        assert!(
            at(&report, boundary)
                .outcomes
                .iter()
                .any(|outcome| outcome.violations.contains(&violation)),
            "missing witness for {scenario:?}: {violation:?}"
        );
    }
}
