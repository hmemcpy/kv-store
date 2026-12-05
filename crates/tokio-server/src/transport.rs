use kv_store::{Command, Config, Engine, Reply, ReplyWire, Store, WriteError};
use std::{
    io::{self, BufRead, IoSlice, Write},
    thread,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::{TcpListener, TcpStream},
    sync::{oneshot, watch},
    task::JoinSet,
    time::{Instant, timeout_at},
};

pub(super) fn run(config: Config) -> io::Result<()> {
    config.validate()?;
    let listener = std::net::TcpListener::bind(config.bind_addr())?;
    listener.set_nonblocking(true)?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_io()
        .enable_time()
        .build()?;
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
                    if let Err(error) = socket.set_nodelay(true) {
                        eprintln!("starting connection: {error}");
                        continue;
                    }
                    connections.spawn(connection(socket, config.io_timeout(), store.clone(), shutdown.subscribe()));
                }
                Ok(_) => {}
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
    io_timeout: Duration,
    store: Store,
    mut stopped: watch::Receiver<bool>,
) -> io::Result<()> {
    const CONNECTION_READ_BUFFER_BYTES: usize = 4 * 1024;
    let mut wire = BufReader::with_capacity(CONNECTION_READ_BUFFER_BYTES, socket);
    while !store.is_stopping() {
        let mut decoder = store.decoder();
        let deadline = deadline_after(Instant::now(), io_timeout)?;
        let read_frame = async {
            loop {
                if store.is_stopping() {
                    return io::Result::Ok(None);
                }
                let buf = match wire.fill_buf().await {
                    Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                    result => result?,
                };
                if buf.is_empty() {
                    if store.is_stopping() {
                        return Ok(None);
                    }
                    return Ok(decoder.eof().map(Err));
                }
                let (consumed, step) = decoder.feed(buf);
                wire.consume(consumed);
                match step {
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
                    match store.try_set(key, value, decoder.into_reservation(), move |result| {
                        let _ = tx.send(result);
                    }) {
                        Ok(()) => rx.await.unwrap_or(Err(WriteError::OutcomeUnknown)),
                        Err(reason) => Err(reason.into()),
                    };
                (result.map_or_else(Reply::Error, |()| Reply::Ok), false)
            }
        };

        let end = deadline_after(Instant::now(), io_timeout)?;
        timeout_at(end, send(wire.get_mut(), reply))
            .await
            .map_err(|_| io::ErrorKind::TimedOut)??;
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

async fn send(socket: &mut TcpStream, reply: Reply) -> io::Result<()> {
    match reply.wire() {
        ReplyWire::Static(bytes) => socket.write_all(bytes).await,
        ReplyWire::Bulk { header, body } => {
            let mut slices = [
                IoSlice::new(header.as_bytes()),
                IoSlice::new(body),
                IoSlice::new(b"\r\n"),
            ];
            let mut remaining = &mut slices[..];
            while !remaining.is_empty() {
                match socket.write_vectored(remaining).await {
                    Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                    Ok(written) => IoSlice::advance_slices(&mut remaining, written),
                    Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                }
            }
            Ok(())
        }
    }
}
