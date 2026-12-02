use super::*;
use std::os::unix::fs::PermissionsExt;

#[test]
fn waits_only_until_the_configured_readiness_deadline() -> Result<()> {
    let dir = TestDir::new("delayed-readiness")?;
    let binary = dir.path().join("delayed-server");
    fs::write(
        &binary,
        "#!/bin/sh\nsleep 0.2\necho 'LISTENING 127.0.0.1:1'\nread -r command\n",
    )?;
    fs::set_permissions(&binary, fs::Permissions::from_mode(0o700))?;

    let short =
        Server::start_with_timeout(&binary, dir.path(), None, &[], Duration::from_millis(20));
    assert!(matches!(short, Err(error) if matches!(
        error.downcast_ref::<mpsc::RecvTimeoutError>(),
        Some(mpsc::RecvTimeoutError::Timeout)
    )));

    let ready = Server::start_with_timeout(&binary, dir.path(), None, &[], Duration::from_secs(3))?;
    assert_eq!(ready.address(), "127.0.0.1:1".parse()?);
    ready.shutdown()
}
