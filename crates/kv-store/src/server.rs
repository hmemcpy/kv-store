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
                if active.load(std::sync::atomic::Ordering::Acquire) >= config.connections {
                    drop(socket);
                } else {
                    match Worker::start(socket, config.timeout, store.clone(), Arc::clone(&active))
                    {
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
        let _ = worker.socket.shutdown(Shutdown::Read);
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
        if workers[i].thread.is_finished() {
            workers.swap_remove(i).join();
        } else {
            i += 1;
        }
    }
}

struct ActiveSlot(Arc<AtomicUsize>);

impl ActiveSlot {
    fn acquire(counter: Arc<AtomicUsize>) -> Self {
        counter.fetch_add(1, AcqRel);
        Self(counter)
    }
}

impl Drop for ActiveSlot {
    fn drop(&mut self) {
        self.0.fetch_sub(1, AcqRel);
    }
}

struct Worker {
    socket: TcpStream,
    thread: JoinHandle<io::Result<()>>,
}

impl Worker {
    fn start(
        socket: TcpStream,
        timeout: Duration,
        store: Store,
        active: Arc<AtomicUsize>,
    ) -> io::Result<Self> {
        socket.set_nonblocking(false)?;
        socket.set_nodelay(true)?;
        let control = socket.try_clone()?;
        let slot = ActiveSlot::acquire(active);
        let thread = thread::Builder::new()
            .name("kv-client".into())
            .spawn(move || {
                let result = connection(&socket, timeout, &store);
                // Release the slot before sending FIN so a client reconnecting on EOF
                // immediately sees the freed capacity even before this thread is reaped.
                drop(slot);
                let _ = socket.shutdown(Shutdown::Both);
                result
            })?;
        Ok(Self {
            socket: control,
            thread,
        })
    }

    fn join(self) {
        match self.thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(e)) if is_expected_disconnect(&e) => {}
            Ok(Err(e)) => eprintln!("connection: {e}"),
            Err(_) => eprintln!("connection worker panicked"),
        }
    }
}

fn connection(socket: &TcpStream, timeout: Duration, store: &Store) -> io::Result<()> {
    const CONNECTION_READ_BUFFER_BYTES: usize = 4 * 1024;
    let mut wire = BufReader::with_capacity(
        CONNECTION_READ_BUFFER_BYTES,
        Socket {
            socket,
            deadline: Instant::now(),
        },
    );
    let mut set_waiter = SetWaiter::new();
    while !store.is_stopping() {
        wire.get_mut().reset(timeout)?;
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
        socket.reset(timeout)?;
        reply.write_to(socket)?;
        if close {
            break;
        }
    }
    Ok(())
}

struct ReplyChannel(mpsc::SyncSender<(Self, Result<(), WriteError>)>);

/// Reuses one bounded reply channel across sequential SETs on a connection.
/// While a SET is in flight, the callback holds the only sender, so a writer
/// panic still disconnects `rx` instead of deadlocking.
struct SetWaiter {
    tx: Option<ReplyChannel>,
    rx: mpsc::Receiver<(ReplyChannel, Result<(), WriteError>)>,
}

impl SetWaiter {
    fn new() -> Self {
        let (tx, rx) = mpsc::sync_channel(1);
        Self {
            tx: Some(ReplyChannel(tx)),
            rx,
        }
    }

    fn submit(
        &mut self,
        store: &Store,
        key: Key,
        value: Value,
        reservation: Reservation,
    ) -> Result<(), WriteError> {
        let tx = match self.tx.take() {
            Some(tx) => tx,
            None => {
                let (tx, rx) = mpsc::sync_channel(1);
                self.rx = rx;
                ReplyChannel(tx)
            }
        };
        store.try_set(key, value, reservation, move |result| {
            let next = ReplyChannel(tx.0.clone());
            let _ = tx.0.send((next, result));
        })?;
        match self.rx.recv() {
            Ok((tx, result)) => {
                self.tx = Some(tx);
                result
            }
            Err(_) => Err(WriteError::OutcomeUnknown),
        }
    }
}

struct Socket<'a> {
    socket: &'a TcpStream,
    deadline: Instant,
}

impl Socket<'_> {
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

impl Read for Socket<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(self.time_left()?))?;
        self.socket.read(bytes)
    }
}
impl Write for Socket<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.time_left()?))?;
        self.socket.write(bytes)
    }
    fn write_vectored(&mut self, bufs: &[IoSlice<'_>]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.time_left()?))?;
        self.socket.write_vectored(bufs)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}
