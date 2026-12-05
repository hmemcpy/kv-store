use super::*;

const LOG: &str = "/store/append.aof";
const DIR: &str = "/store";

const OK: &[u8] = b"+OK\r\n";
const NIL: &[u8] = b"$-1\r\n";
const VALUE: &[u8] = b"$14\r\nheld-value-two\r\n";
const UNKNOWN: &[u8] = b"-ERR OUTCOME_UNKNOWN\r\n";
const UNAVAILABLE: &[u8] = b"-ERR WRITES_UNAVAILABLE\r\n";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A call without a payload.
fn call(kind: &str, fd: i32, result: i64, path: &str) -> String {
    format!("1.000000000 {kind} fd={fd} ret={result} errno=0 len=0 path={path}\n")
}

/// A call with a payload of `bytes`, all of which the call wrote.
fn carrying(kind: &str, fd: i32, bytes: &[u8], path: &str) -> String {
    format!(
        "1.000000000 {kind} fd={fd} ret={} errno=0 len={} data={} path={path}\n",
        bytes.len(),
        bytes.len(),
        hex(bytes)
    )
}

/// A reply on a socket.
fn reply(bytes: &[u8]) -> String {
    carrying("SEND", 9, bytes, "socket:[1]")
}

/// The record of one SET, appended to the log.
fn record(fd: i32, len: usize) -> String {
    let mut bytes = vec![0u8; len.min(24)];
    bytes[0] = 1;
    format!(
        "1.000000000 WRITE fd={fd} ret={len} errno=0 len={len} data={} path={LOG}\n",
        hex(&bytes)
    )
}

/// The fdatasync that fails with the injected error.
fn failed_sync(fd: i32) -> String {
    format!("1.000000000 FDATASYNC_END fd={fd} ret=-1 errno=5 len=0 path={LOG}\n")
}

fn startup() -> String {
    call("FSYNC_BEGIN", 7, 0, LOG)
        + &call("FSYNC_END", 7, 0, LOG)
        + &call("FSYNC_BEGIN", 5, 0, DIR)
        + &call("FSYNC_END", 5, 0, DIR)
        + &carrying("WRITE", 1, b"LISTENING 127.0.0.1:1\n", "pipe:[1]")
}

/// One SET that is appended, synced, answered, and then read back.
fn synced_set() -> String {
    record(7, 38)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG)
        + &reply(OK)
        + &reply(VALUE)
}

/// One SET whose sync fails. The replies come after the failure.
fn failed_set() -> String {
    record(7, 35)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &failed_sync(7)
        + &reply(UNKNOWN)
        + &reply(NIL)
        + &reply(UNAVAILABLE)
}

fn trace(text: &str) -> Trace {
    Trace::parse(text, Path::new(DIR)).unwrap_or_else(|e| panic!("unreadable trace: {e}"))
}

/// The check's error for a run it must refuse.
fn refused(text: &str, records: &[usize], held: bool, failing: bool) -> String {
    match trace(text).check(records, held, failing) {
        Ok(()) => panic!("the check accepted a broken run"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn accepts_ok_and_value_after_the_sync_that_covers_the_record() {
    let text = startup()
        + &record(7, 33)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG)
        + &reply(OK)
        + &record(7, 38)
        + &call("FDATASYNC_BEGIN", 7, 2, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG)
        + &reply(OK)
        + &reply(VALUE);
    trace(&text)
        .check(&[33, 38], true, false)
        .unwrap_or_else(|e| panic!("{e}"));
}

#[test]
fn accepts_a_failed_sync_that_is_reported_after_it_happens() {
    trace(&(startup() + &failed_set()))
        .check(&[], false, true)
        .unwrap_or_else(|e| panic!("{e}"));
}

#[test]
fn rejects_ok_sent_before_the_record_is_synced() {
    let text = startup() + &record(7, 38) + &reply(OK);
    assert!(refused(&text, &[38], false, false).contains("0 of 38 record bytes synced"));
}

#[test]
fn rejects_ok_sent_while_the_held_sync_is_still_running() {
    let text = startup()
        + &record(7, 38)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &reply(OK)
        + &call("FDATASYNC_END", 7, 0, LOG);
    assert!(refused(&text, &[38], false, false).contains("bytes synced"));
}

#[test]
fn rejects_ok_sent_before_the_record_is_appended() {
    let text = startup() + &reply(OK);
    assert!(refused(&text, &[38], false, false).contains("0 of 38 record bytes synced"));
}

#[test]
fn rejects_a_value_sent_before_its_record_is_synced() {
    let text = startup()
        + &record(7, 38)
        + &reply(VALUE)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG)
        + &reply(OK);
    assert!(
        refused(&text, &[38], true, false).contains("value went out before its record was synced")
    );
}

#[test]
fn accepts_vectored_and_partial_value_replies_after_sync() {
    for kind in ["WRITEV", "SENDMSG"] {
        let whole = startup()
            + &record(7, 38)
            + &call("FDATASYNC_BEGIN", 7, 1, LOG)
            + &call("FDATASYNC_END", 7, 0, LOG)
            + &reply(OK)
            + &carrying(kind, 9, VALUE, "socket:[1]");
        trace(&whole)
            .check(&[38], true, false)
            .unwrap_or_else(|e| panic!("{kind} whole: {e}"));

        let partial = startup()
            + &record(7, 38)
            + &call("FDATASYNC_BEGIN", 7, 1, LOG)
            + &call("FDATASYNC_END", 7, 0, LOG)
            + &reply(OK)
            + &carrying(kind, 9, &VALUE[..10], "socket:[1]")
            + &carrying(kind, 9, &VALUE[10..], "socket:[1]");
        trace(&partial)
            .check(&[38], true, false)
            .unwrap_or_else(|e| panic!("{kind} partial: {e}"));
    }
}

#[test]
fn rejects_a_vectored_value_sent_before_its_record_is_synced() {
    for kind in ["WRITEV", "SENDMSG"] {
        let text = startup()
            + &record(7, 38)
            + &carrying(kind, 9, &VALUE[..10], "socket:[1]")
            + &carrying(kind, 9, &VALUE[10..], "socket:[1]")
            + &call("FDATASYNC_BEGIN", 7, 1, LOG)
            + &call("FDATASYNC_END", 7, 0, LOG)
            + &reply(OK);
        assert!(
            refused(&text, &[38], true, false)
                .contains("value went out before its record was synced"),
            "{kind}"
        );
    }
}

#[test]
fn rejects_a_missing_held_value_observation() {
    let text = startup()
        + &record(7, 38)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG)
        + &reply(OK);
    assert!(
        refused(&text, &[38], true, false)
            .contains("the shim logged no reply carrying the held value")
    );
}

#[test]
fn rejects_a_missing_ok_reply() {
    let text = startup()
        + &record(7, 38)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG);
    assert!(refused(&text, &[38], false, false).contains("not intercepting every call"));
}

#[test]
fn rejects_a_short_record_even_when_the_sync_returned() {
    // The write returned fewer bytes than the record needs.
    let mut short = record(7, 38);
    short = short.replace("ret=38", "ret=20");
    let text = startup()
        + &short
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG)
        + &reply(OK);
    assert!(refused(&text, &[38], false, false).contains("20 of 38 record bytes synced"));
}

#[test]
fn rejects_startup_without_the_directory_sync() {
    let text = call("FSYNC_BEGIN", 7, 0, LOG)
        + &call("FSYNC_END", 7, 0, LOG)
        + &carrying("WRITE", 1, b"LISTENING 127.0.0.1:1\n", "pipe:[1]");
    assert!(
        refused(&text, &[], false, false)
            .contains("directory was not synced before the server announced readiness")
    );
}

#[test]
fn rejects_startup_without_the_log_sync() {
    let text = call("FSYNC_BEGIN", 5, 0, DIR)
        + &call("FSYNC_END", 5, 0, DIR)
        + &carrying("WRITE", 1, b"LISTENING 127.0.0.1:1\n", "pipe:[1]");
    assert!(
        refused(&text, &[], false, false)
            .contains("log file was not synced before the server announced readiness")
    );
}

#[test]
fn rejects_a_directory_synced_before_the_log_file() {
    let text = call("FSYNC_BEGIN", 5, 0, DIR)
        + &call("FSYNC_END", 5, 0, DIR)
        + &call("FSYNC_BEGIN", 7, 0, LOG)
        + &call("FSYNC_END", 7, 0, LOG)
        + &carrying("WRITE", 1, b"LISTENING 127.0.0.1:1\n", "pipe:[1]");
    assert!(refused(&text, &[], false, false).contains("directory was synced before the log file"));
}

#[test]
fn rejects_a_sync_of_another_file() {
    let text = startup() + &call("FSYNC_END", 6, 0, "/store/LOCK") + &synced_set();
    assert!(refused(&text, &[38], false, false).contains("synced /store/LOCK"));
}

#[test]
fn rejects_a_missing_ready_line() {
    let text = call("FSYNC_END", 7, 0, LOG) + &synced_set();
    assert!(refused(&text, &[38], false, false).contains("no LISTENING line"));
}

#[test]
fn rejects_an_append_after_a_failed_sync() {
    let text = startup() + &failed_set() + &record(7, 35) + &reply(OK);
    assert!(refused(&text, &[], false, true).contains("appended to the log after a sync failed"));
}

#[test]
fn rejects_another_sync_after_a_failed_sync() {
    let text = startup() + &failed_set() + &call("FDATASYNC_BEGIN", 7, 2, LOG);
    assert!(refused(&text, &[], false, true).contains("another fdatasync after one failed"));
}

#[test]
fn rejects_a_failed_sync_reported_before_it_happens() {
    let text = startup()
        + &record(7, 35)
        + &reply(UNKNOWN)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &failed_sync(7)
        + &reply(UNAVAILABLE);
    assert!(refused(&text, &[], false, true).contains("before the sync failed"));
}

#[test]
fn rejects_a_failed_sync_without_the_replies_it_must_cause() {
    let unknown_missing = startup()
        + &record(7, 35)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &failed_sync(7)
        + &reply(UNAVAILABLE);
    assert!(refused(&unknown_missing, &[], false, true).contains("no OUTCOME_UNKNOWN reply"));
    let unavailable_missing = startup()
        + &record(7, 35)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &failed_sync(7)
        + &reply(UNKNOWN);
    assert!(
        refused(&unavailable_missing, &[], false, true).contains("no WRITES_UNAVAILABLE reply")
    );
}

#[test]
fn rejects_an_injected_failure_in_a_run_that_should_not_fail() {
    assert!(
        refused(&(startup() + &failed_set()), &[], false, false)
            .contains("a sync failed although none was injected")
    );
}

#[test]
fn rejects_a_failed_run_with_no_failed_sync() {
    // The replies claim a failure that the log does not show.
    let text = startup()
        + &record(7, 35)
        + &call("FDATASYNC_BEGIN", 7, 1, LOG)
        + &call("FDATASYNC_END", 7, 0, LOG)
        + &reply(UNKNOWN)
        + &reply(UNAVAILABLE);
    assert!(refused(&text, &[], false, true).contains("no failed fdatasync"));
}

#[test]
fn rejects_ok_in_a_run_whose_sync_failed() {
    let text = startup() + &failed_set() + &reply(OK);
    assert!(refused(&text, &[], false, true).contains("not answered OK"));
}

#[test]
fn reads_the_bytes_a_write_returned_and_a_path_with_spaces() {
    let text = "1.5 WRITE fd=7 ret=10 errno=0 len=33 data=0102 path=/my dir/append.aof\n";
    let parsed = Trace::parse(text, Path::new("/my dir")).unwrap_or_else(|e| panic!("{e}"));
    let call = &parsed.calls[0];
    assert_eq!(call.kind, Kind::Write);
    assert_eq!(
        (call.fd, call.result, call.path.as_str()),
        (7, 10, "/my dir/append.aof")
    );
    assert_eq!(call.data, [1, 2]);
    assert!(parsed.is_log(call) && !parsed.is_dir(call));
}

#[test]
fn rejects_an_unreadable_line() {
    assert!(Trace::parse("garbage\n", Path::new(DIR)).is_err());
    assert!(
        Trace::parse(
            "1.0 WRITE fd=x ret=1 errno=0 len=0 path=/f\n",
            Path::new(DIR)
        )
        .is_err()
    );
}
