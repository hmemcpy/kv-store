#![forbid(unsafe_code)]

mod connection;
mod line;

use kv_store::{Config, Engine, Store, WireLimits};
use std::{
    ffi::OsString,
    io::{self, BufRead, Write},
    thread,
    time::Duration,
};
use tokio::{net::TcpListener, sync::watch, task::JoinSet};

#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Experiment {
    #[default]
    Baseline,
    Concurrent,
    Line,
    Raw,
    GenericError,
}

#[derive(Clone, Copy)]
struct Settings {
    experiment: Experiment,
    timeout: Duration,
    limits: WireLimits,
}

fn options(mut args: impl Iterator<Item = OsString>) -> io::Result<(Config, Experiment)> {
    let mut experiment = None;
    let mut common = Vec::new();
    while let Some(flag) = args.next() {
        let value = args.next().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("missing value for {}", flag.to_string_lossy()),
            )
        })?;
        if flag == "--experiment" {
            if experiment.is_some() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "duplicate --experiment",
                ));
            }
            experiment = Some(match value.to_str() {
                Some("baseline" | "fenced-dispatch") => Experiment::Baseline,
                Some("concurrent-dispatch") => Experiment::Concurrent,
                Some("line-protocol") => Experiment::Line,
                Some("raw-boundary") => Experiment::Raw,
                Some("generic-error") => Experiment::GenericError,
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "unknown --experiment",
                    ));
                }
            });
        } else {
            common.extend([flag, value]);
        }
    }
    Ok((Config::parse(common)?, experiment.unwrap_or_default()))
}

fn main() {
    if let Err(error) = run() {
        eprintln!("kv-tokio-experiment: {error}");
        std::process::exit(1);
    }
}

fn run() -> io::Result<()> {
    let (config, experiment) = options(std::env::args_os().skip(1))?;
    let listener = std::net::TcpListener::bind(config.bind_addr())?;
    listener.set_nonblocking(true)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()?;
    let engine = Engine::start(config.clone())?;
    let settings = Settings {
        experiment,
        timeout: config.io_timeout(),
        limits: config.wire_limits(),
    };
    let served = runtime.block_on(async {
        serve(
            TcpListener::from_std(listener)?,
            store_with_stdin(engine.store())?,
            config.connection_limit(),
            settings,
        )
        .await
    });
    let stopped = engine.stop();
    served.and(stopped)
}

fn store_with_stdin(store: Store) -> io::Result<(Store, watch::Sender<bool>)> {
    let (shutdown, _) = watch::channel(false);
    let stdin_shutdown = shutdown.clone();
    let stdin_store = store.clone();
    thread::Builder::new()
        .name("kv-stdin".into())
        .spawn(move || {
            for line in io::stdin().lock().lines() {
                match line {
                    Ok(line) if line == "shutdown" => {
                        stdin_store.stop_admission();
                        stdin_shutdown.send_replace(true);
                        return;
                    }
                    Ok(_) => {}
                    Err(error) => {
                        eprintln!("stdin: {error}");
                        return;
                    }
                }
            }
        })?;
    Ok((store, shutdown))
}

async fn serve(
    listener: TcpListener,
    (store, shutdown): (Store, watch::Sender<bool>),
    connection_limit: usize,
    settings: Settings,
) -> io::Result<()> {
    {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "LISTENING {}", listener.local_addr()?)?;
        stdout.flush()?;
    }
    let mut stopped = shutdown.subscribe();
    let mut connections = JoinSet::new();
    let mut id = 0u64;
    let mut health = tokio::time::interval(Duration::from_millis(2));
    health.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let result = loop {
        if store.is_stopping() {
            break Ok(());
        }
        tokio::select! {
            biased;
            _ = stopped.changed() => break Ok(()),
            Some(result) = connections.join_next(), if !connections.is_empty() => report(result),
            _ = health.tick() => {}
            result = listener.accept() => match result {
                Ok((socket, _)) if connections.len() < connection_limit && !store.is_stopping() => {
                    let Some(next) = id.checked_add(1) else {
                        break Err(io::Error::other("connection IDs exhausted"));
                    };
                    id = next;
                    if let Err(error) = socket.set_nodelay(true) {
                        eprintln!("starting connection: {error}");
                        continue;
                    }
                    connections.spawn(connection::run(socket, id, settings, store.clone(), shutdown.subscribe()));
                }
                Ok(_) => {}
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => break Err(error),
            },
        }
    };
    store.stop_admission();
    drop(listener);
    shutdown.send_replace(true);
    while let Some(result) = connections.join_next().await {
        report(result);
    }
    result
}

fn report(result: Result<io::Result<()>, tokio::task::JoinError>) {
    match result {
        Ok(Ok(())) => {}
        Ok(Err(error))
            if matches!(
                error.kind(),
                io::ErrorKind::ConnectionReset
                    | io::ErrorKind::BrokenPipe
                    | io::ErrorKind::UnexpectedEof
                    | io::ErrorKind::TimedOut
                    | io::ErrorKind::WouldBlock
            ) => {}
        Ok(Err(error)) => eprintln!("connection: {error}"),
        Err(error) => eprintln!("connection task: {error}"),
    }
}
