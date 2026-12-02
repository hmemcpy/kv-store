#![forbid(unsafe_code)]

use kv_store::{Command, Config, Engine, Reply, RequestId, Store, WriteError};
use std::{
    io::{self, BufRead, Write},
    thread,
    time::Duration,
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
    task::JoinSet,
    time::{Instant, timeout_at},
};

fn main() {
    if let Err(error) = run() {
        eprintln!("kv-tokio-server: {error}");
        std::process::exit(1);
    }
}

fn run() -> io::Result<()> {
    let config = Config::parse(std::env::args_os().skip(1))?;
    let listener = std::net::TcpListener::bind(config.bind_addr())?;
    listener.set_nonblocking(true)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()?;
    // Recovery and writer join run outside the Tokio runtime.
    let engine = Engine::start(config.clone())?;
    let serving = runtime
        .block_on(async { serve(TcpListener::from_std(listener)?, &config, engine.store()).await });
    let stopped = engine.stop();
    serving.and(stopped)
}

async fn serve(listener: TcpListener, config: &Config, store: Store) -> io::Result<()> {
    let (shutdown, mut stopped) = watch::channel(false);
    let stdin = {
        let store = store.clone();
        let shutdown = shutdown.clone();
        thread::Builder::new()
            .name("kv-stdin".into())
            .spawn(move || {
                for line in io::stdin().lock().lines() {
                    match line {
                        Ok(line) if line == "shutdown" => {
                            store.stop_admission();
                            let _ = shutdown.send(true);
                            break;
                        }
                        Ok(_) => {}
                        Err(error) => {
                            eprintln!("stdin: {error}");
                            break;
                        }
                    }
                }
            })?
    };
    {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "LISTENING {}", listener.local_addr()?)?;
        stdout.flush()?;
    }

    let mut connections = JoinSet::new();
    let mut last_connection = 0u64;
    // Fatal publication failure can stop the store without a command on stdin.
    let mut health_check = tokio::time::interval(Duration::from_millis(2));
    health_check.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let result = loop {
        if store.is_stopping() {
            break Ok(());
        }
        tokio::select! {
            biased;
            _ = stopped.changed() => break Ok(()),
            Some(result) = connections.join_next(), if !connections.is_empty() => {
                connection_result(result);
            }
            _ = health_check.tick() => {}
            accepted = listener.accept() => match accepted {
                Ok((socket, _)) if connections.len() < config.connection_limit() && !store.is_stopping() => {
                    let Some(id) = last_connection.checked_add(1) else {
                        break Err(io::Error::other("connection IDs exhausted"));
                    };
                    last_connection = id;
                    if let Err(error) = socket.set_nodelay(true) {
                        eprintln!("starting connection: {error}");
                        continue;
                    }
                    connections.spawn(connection(socket, id, config.io_timeout(), store.clone(), shutdown.subscribe()));
                }
                Ok(_) => {} // Close excess connections without spawning a task.
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => break Err(error),
            },
        }
    };

    store.stop_admission();
    drop(listener);
    let _ = shutdown.send(true);
    while let Some(result) = connections.join_next().await {
        connection_result(result);
    }
    // Stdin may still be open if serving ended because of a listener/store error.
    if stdin.is_finished() && stdin.join().is_err() {
        eprintln!("stdin monitor panicked");
    }
    result
}

fn connection_result(result: Result<io::Result<()>, tokio::task::JoinError>) {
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

async fn connection(
    socket: TcpStream,
    id: u64,
    io_timeout: Duration,
    store: Store,
    mut stopped: watch::Receiver<bool>,
) -> io::Result<()> {
    let mut wire = BufReader::with_capacity(4096, socket);
    let mut request = 0u64;
    while !store.is_stopping() {
        request = request
            .checked_add(1)
            .ok_or_else(|| io::Error::other("request IDs exhausted"))?;
        let id = RequestId {
            connection: id,
            request,
        };
        let mut decoder = store.decoder(id);
        let deadline = deadline_after(Instant::now(), io_timeout)?;
        let read_frame = async {
            loop {
                if store.is_stopping() {
                    return Ok(None);
                }
                if Instant::now() >= deadline {
                    return Err(io::Error::from(io::ErrorKind::TimedOut));
                }
                let count = match wire.read(decoder.read_target()).await {
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    result => result?,
                };
                if count == 0 {
                    if store.is_stopping() {
                        return Ok(None);
                    }
                    return Ok(decoder.eof().map(Err));
                }
                match decoder.advance(count) {
                    Ok(None) => {}
                    Ok(Some(command)) => return Ok(Some(Ok(command))),
                    Err(error) => return Ok(Some(Err(error))),
                }
            }
        };
        let decoded = tokio::select! {
            biased;
            _ = stopped.changed() => break,
            result = timeout_at(deadline, read_frame) => result.map_err(|_| io::ErrorKind::TimedOut)??,
        };
        let (reply, close) = match decoded {
            None => break,
            Some(Err(error)) => {
                drop(decoder);
                (Reply::Error(error.reason.into()), error.close)
            }
            Some(Ok(Command::Get { key })) => {
                drop(decoder);
                if store.is_stopping() {
                    break;
                }
                (
                    store
                        .get(&key)
                        .map_or_else(|reason| Reply::Error(reason.into()), Reply::Value),
                    false,
                )
            }
            Some(Ok(Command::Set { key, value })) => {
                let (tx, rx) = oneshot::channel();
                let result =
                    match store.try_set(id, key, value, decoder.into_reservation(), move |result| {
                        let _ = tx.send(result);
                    }) {
                        Ok(()) => rx.await.unwrap_or(Err(WriteError::OutcomeUnknown)),
                        Err(reason) => Err(reason.into()),
                    };
                (result.map_or_else(Reply::Error, |()| Reply::Ok), false)
            }
        };

        // An admitted SET keeps running and may reply even after the listener stops.
        let start = std::time::Instant::now();
        let end = deadline_after(Instant::from_std(start), io_timeout)?;
        let sent = timeout_at(end, send(wire.get_mut(), &reply)).await;
        store.record_socket_output(start);
        sent.map_err(|_| io::ErrorKind::TimedOut)??;
        if close {
            break;
        }
    }
    Ok(())
}

fn deadline_after(start: Instant, limit: Duration) -> io::Result<Instant> {
    start
        .checked_add(limit)
        .ok_or_else(|| io::Error::other("deadline overflow"))
}

async fn send(socket: &mut TcpStream, reply: &Reply) -> io::Result<()> {
    socket.write_all(&reply.header()).await?;
    if let Some(bytes) = reply.body() {
        socket.write_all(bytes).await?;
        socket.write_all(b"\r\n").await?;
    }
    Ok(())
}
