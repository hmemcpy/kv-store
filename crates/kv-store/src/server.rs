use crate::{
    Command, Config, Engine, Key, ReadError, Rejection, Reply, Reservation, Store, Value,
    WriteError,
};
use std::{
    io::{self, BufRead, BufReader, IoSlice, Read, Write},
    net::{Shutdown, SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering::AcqRel},
        mpsc,
    },
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub fn spawn_stdin_shutdown(store: Store) -> io::Result<JoinHandle<()>> {
    thread::Builder::new()
        .name("kv-stdin".into())
        .spawn(move || {
            for line in io::stdin().lock().lines() {
                match line {
                    Ok(line) if line == "shutdown" => {
                        store.stop_admission();
                        break;
                    }
                    Ok(_) => {}
                    Err(e) => {
                        eprintln!("stdin: {e}");
                        break;
                    }
                }
            }
        })
}

pub fn announce_listening(addr: SocketAddr) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    writeln!(stdout, "LISTENING {addr}")?;
    stdout.flush()
}

pub fn is_expected_disconnect(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::ConnectionReset
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::UnexpectedEof
            | io::ErrorKind::TimedOut
            | io::ErrorKind::WouldBlock
    )
}

pub fn run(config: Config) -> io::Result<()> {
    config.validate()?;
    let listener = TcpListener::bind(config.bind)?;
    let listen_addr = listener.local_addr()?;
    let engine = Engine::start(config.clone())?;
    let store = engine.store();
    store.on_stop(move || {
        let _ = TcpStream::connect_timeout(&listen_addr, Duration::from_millis(100));
    });
    let stdin = spawn_stdin_shutdown(store.clone())?;
    announce_listening(listen_addr)?;
    let mut workers = Vec::<Worker>::new();
    let active = Arc::new(AtomicUsize::new(0));
    let result = loop {
        reap_finished(&mut workers);
        if store.is_stopping() {
            break Ok(());
        }
        match listener.accept() {
            Ok((socket, _)) => {
                if store.is_stopping() {
                    drop(socket);
                    break Ok(());
                }
                reap_finished(&mut workers);
                if active.load(std::sync::atomic::Ordering::Acquire) >= config.max_connections {
                    drop(socket);
                } else {
                    match Worker::start(
                        socket,
                        config.io_timeout,
                        store.clone(),
                        Arc::clone(&active),
                    ) {
                        Ok(worker) => workers.push(worker),
                        Err(e) => eprintln!("starting connection: {e}"),
                    }
                }
            }
            Err(e) if e.kind() == io::ErrorKind::Interrupted => {}
            Err(e) => break Err(e),
        }
    };
    store.stop_admission();
    drop(listener);
    for worker in &workers {
        let _ = worker.shutdown_handle.shutdown(Shutdown::Read);
    }
    for worker in workers {
        worker.join();
    }
    if stdin.is_finished() && stdin.join().is_err() {
        eprintln!("stdin monitor panicked");
    }
    let stopped = engine.stop();
    result.and(stopped)
}

fn reap_finished(workers: &mut Vec<Worker>) {
    let mut i = 0;
    while i < workers.len() {
        if workers[i].worker_thread.is_finished() {
            workers.swap_remove(i).join();
        } else {
            i += 1;
        }
    }
}

struct ActiveConnectionGuard {
    active_connections: Arc<AtomicUsize>,
}

impl ActiveConnectionGuard {
    fn acquire(active_connections: Arc<AtomicUsize>) -> Self {
        active_connections.fetch_add(1, AcqRel);
        Self { active_connections }
    }
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.active_connections.fetch_sub(1, AcqRel);
    }
}

struct Worker {
    shutdown_handle: TcpStream,
    worker_thread: JoinHandle<io::Result<()>>,
}

impl Worker {
    fn start(
        socket: TcpStream,
        io_timeout: Duration,
        store: Store,
        active_connections: Arc<AtomicUsize>,
    ) -> io::Result<Self> {
        socket.set_nonblocking(false)?;
        socket.set_nodelay(true)?;
        let shutdown_handle = socket.try_clone()?;
        let guard = ActiveConnectionGuard::acquire(active_connections);
        let worker_thread = thread::Builder::new()
            .name("kv-client".into())
            .spawn(move || {
                let result = connection(&socket, io_timeout, &store);
                // Release the slot before sending FIN so a client reconnecting on EOF
                // immediately sees the freed capacity even before this thread is reaped.
                drop(guard);
                let _ = socket.shutdown(Shutdown::Both);
                result
            })?;
        Ok(Self {
            shutdown_handle,
            worker_thread,
        })
    }

    fn join(self) {
        match self.worker_thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(e)) if is_expected_disconnect(&e) => {}
            Ok(Err(e)) => eprintln!("connection: {e}"),
            Err(_) => eprintln!("connection worker panicked"),
        }
    }
}

fn connection(stream: &TcpStream, io_timeout: Duration, store: &Store) -> io::Result<()> {
    const CONNECTION_READ_BUFFER_BYTES: usize = 4 * 1024;
    let mut wire = BufReader::with_capacity(
        CONNECTION_READ_BUFFER_BYTES,
        DeadlineStream {
            stream,
            deadline: Instant::now(),
        },
    );
    let mut set_waiter = SetWaiter::new();
    while !store.is_stopping() {
        wire.get_mut().reset(io_timeout)?;
        let mut decoder = store.decoder();
        let (reply, close) = loop {
            if store.is_stopping() {
                return Ok(());
            }
            wire.get_ref().time_left()?;
            let buf = match wire.fill_buf() {
                Ok(buf) => buf,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if buf.is_empty() {
                if store.is_stopping() {
                    return Ok(());
                }
                let Some(error) = decoder.eof() else {
                    return Ok(());
                };
                drop(decoder);
                break (Reply::Error(error.reason.into()), error.close);
            }
            let (consumed, step) = decoder.feed(buf);
            wire.consume(consumed);
            match step {
                Ok(None) => {}
                Ok(Some(Command::Get { key })) => {
                    drop(decoder);
                    match store.get(&key) {
                        Ok(value) => break (Reply::Value(value), false),
                        Err(ReadError::Busy) => {
                            break (Reply::Error(Rejection::Busy.into()), false);
                        }
                        Err(ReadError::Unavailable) => return Ok(()),
                    }
                }
                Ok(Some(Command::Set { key, value })) => {
                    let result = set_waiter.submit(store, key, value, decoder.into_reservation());
                    break (result.map_or_else(Reply::Error, |()| Reply::Ok), false);
                }
                Err(error) => {
                    drop(decoder);
                    break (Reply::Error(error.reason.into()), error.close);
                }
            }
        };
        let socket = wire.get_mut();
        socket.reset(io_timeout)?;
        reply.write_to(socket)?;
        if close {
            break;
        }
    }
    Ok(())
}

struct ReplySender(mpsc::SyncSender<(Self, Result<(), WriteError>)>);

/// Reuses one bounded reply channel across sequential SETs on a connection.
/// While a SET is in flight, the callback holds the only sender, so a writer
/// panic still disconnects `reply_rx` instead of deadlocking.
struct SetWaiter {
    reply_tx: Option<ReplySender>,
    reply_rx: mpsc::Receiver<(ReplySender, Result<(), WriteError>)>,
}

impl SetWaiter {
    fn new() -> Self {
        let (tx, rx) = mpsc::sync_channel(1);
        Self {
            reply_tx: Some(ReplySender(tx)),
            reply_rx: rx,
        }
    }

    fn submit(
        &mut self,
        store: &Store,
        key: Key,
        value: Value,
        reservation: Reservation,
    ) -> Result<(), WriteError> {
        let sender = match self.reply_tx.take() {
            Some(sender) => sender,
            None => {
                let (tx, rx) = mpsc::sync_channel(1);
                self.reply_rx = rx;
                ReplySender(tx)
            }
        };
        store.try_set(key, value, reservation, move |outcome| {
            let next = ReplySender(sender.0.clone());
            let _ = sender.0.send((next, outcome));
        })?;
        match self.reply_rx.recv() {
            Ok((sender, outcome)) => {
                self.reply_tx = Some(sender);
                outcome
            }
            Err(_) => Err(WriteError::OutcomeUnknown),
        }
    }
}

struct DeadlineStream<'a> {
    stream: &'a TcpStream,
    deadline: Instant,
}

impl DeadlineStream<'_> {
    fn reset(&mut self, timeout: Duration) -> io::Result<()> {
        self.deadline = Instant::now()
            .checked_add(timeout)
            .ok_or_else(|| io::Error::other("deadline overflow"))?;
        Ok(())
    }
    fn time_left(&self) -> io::Result<Duration> {
        let limit = self.deadline.saturating_duration_since(Instant::now());
        if limit.is_zero() {
            return Err(io::ErrorKind::TimedOut.into());
        }
        Ok(limit)
    }
}

impl Read for DeadlineStream<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.stream.set_read_timeout(Some(self.time_left()?))?;
        self.stream.read(bytes)
    }
}
impl Write for DeadlineStream<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.time_left()?))?;
        self.stream.write(bytes)
    }
    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.stream.set_write_timeout(Some(self.time_left()?))?;
        self.stream.write_vectored(bufs)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}
