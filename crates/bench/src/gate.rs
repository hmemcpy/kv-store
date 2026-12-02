use crate::wire::Wire;
use crate::{Config, load};
use kv_persistence_model::{Call, Operation, SetOutcome, check_history};
use kv_validation::{Client, Command, Reply, Server};
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

fn get(wire: Wire, client: &mut Client, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
    match wire.request(client, Command::Get(key.to_vec()))? {
        Reply::Bulk(value) => Ok(value),
        _ => Err(io::Error::other("unexpected history gate GET reply")),
    }
}

fn session(
    wire: Wire,
    client: &mut Client,
    key: &[u8],
    value: &[u8],
    clock: Instant,
) -> io::Result<[Operation; 2]> {
    // Use the wire outcome, not an assumed order between the two sockets. Controlled
    // error outcomes are checked separately by the fault-injection validator.
    let now = || u64::try_from(clock.elapsed().as_nanos()).unwrap_or(u64::MAX);
    let invoked = now();
    if wire.request(client, Command::Set(key.to_vec(), value.to_vec()))? != Reply::Ok {
        return Err(io::Error::other("history gate SET was not acknowledged"));
    }
    let written = Operation {
        invoked,
        completed: now(),
        call: Call::Set {
            value: value.to_vec(),
            outcome: SetOutcome::Committed,
        },
    };
    let invoked = now();
    let read = get(wire, client, key)?;
    Ok([
        written,
        Operation {
            invoked,
            completed: now(),
            call: Call::Get(read),
        },
    ])
}

pub fn run(
    config: &Config,
    wire: Wire,
    binary: &Path,
    dir: &Path,
    args: &[&str],
) -> kv_validation::Result<()> {
    let data = dir.join("data");
    fs::create_dir_all(&data)?;
    let server = Server::start_with_timeout(binary, &data, None, args, config.startup_timeout)?;
    let key = load::key(config, b'h', 0);
    let mut first = Client::connect(server.address(), config.timeout)?;
    if get(wire, &mut first, &key)?.is_some() {
        return Err(io::Error::other("history gate must start with a missing key").into());
    }
    let clock = Instant::now();
    let one = vec![1; config.value_bytes.min(1)];
    let two = vec![2; config.value_bytes.min(1)];
    let operations = if config.clients > 1 {
        let mut second = Client::connect(server.address(), config.timeout)?;
        let start = Barrier::new(2);
        thread::scope(|scope| {
            let worker = thread::Builder::new()
                .name("bench-history".into())
                .spawn_scoped(scope, || {
                    start.wait();
                    session(wire, &mut second, &key, &two, clock)
                })?;
            start.wait();
            let main = session(wire, &mut first, &key, &one, clock);
            let other = worker
                .join()
                .map_err(|_| io::Error::other("history client panicked"))?;
            Ok::<_, io::Error>(
                Vec::from(main?)
                    .into_iter()
                    .chain(other?)
                    .collect::<Vec<_>>(),
            )
        })?
    } else {
        Vec::from(session(wire, &mut first, &key, &one, clock)?)
    };
    drop(first);
    server.shutdown()?;
    let restarted = Server::start_with_timeout(binary, &data, None, args, config.startup_timeout)?;
    let recovered = get(
        wire,
        &mut Client::connect(restarted.address(), config.timeout)?,
        &key,
    )?;
    restarted.shutdown()?;
    let result = check_history(None, &operations, Some(recovered.as_deref()));
    fs::write(
        dir.join("history.txt"),
        format!(
            "initial=missing\noperations={operations:#?}\nrecovered={recovered:?}\ncheck_history={result:?}\n"
        ),
    )?;
    if !result.map_err(io::Error::other)? {
        return Err(
            io::Error::other("normal-path and recovered values failed the history gate").into(),
        );
    }
    if !config.keep_data {
        fs::remove_dir_all(data)?;
    }
    Ok(())
}
