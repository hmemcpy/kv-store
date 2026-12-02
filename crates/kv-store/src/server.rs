use crate::{Command, Config, Engine, Reply, Store, WriteError};
use std::{
    io::{self, BufRead, BufReader, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    sync::mpsc,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub fn run(args: impl IntoIterator<Item = std::ffi::OsString>) -> io::Result<()> {
    serve(Config::parse(args)?)
}

fn serve(config: Config) -> io::Result<()> {
    let listener = TcpListener::bind(config.bind)?;
    listener.set_nonblocking(true)?;
    let engine = Engine::start(config.clone())?;
    let store = engine.store();
    let stdin = {
        let store = store.clone();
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
            })?
    };
    {
        let mut stdout = io::stdout().lock();
        writeln!(stdout, "LISTENING {}", listener.local_addr()?)?;
        stdout.flush()?;
    }
    let mut workers = Vec::<Worker>::new();
    let result = loop {
        let mut i = 0;
        while i < workers.len() {
            if workers[i].thread.is_finished() {
                workers.swap_remove(i).join();
            } else {
                i += 1;
            }
        }
        if store.is_stopping() {
            break Ok(());
        }
        match listener.accept() {
            Ok((socket, _)) if workers.len() == config.connections => {
                drop(socket);
            }
            Ok((socket, _)) if !store.is_stopping() => {
                match Worker::start(socket, config.timeout, store.clone()) {
                    Ok(worker) => workers.push(worker),
                    Err(e) => eprintln!("starting connection: {e}"),
                }
            }
            Ok(_) => break Ok(()),
            Err(e)
                if matches!(
                    e.kind(),
                    io::ErrorKind::Interrupted | io::ErrorKind::WouldBlock
                ) =>
            {
                thread::sleep(Duration::from_millis(2));
            }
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

struct Worker {
    socket: TcpStream,
    thread: JoinHandle<io::Result<()>>,
}

impl Worker {
    fn start(socket: TcpStream, timeout: Duration, store: Store) -> io::Result<Self> {
        socket.set_nonblocking(false)?;
        socket.set_nodelay(true)?;
        let control = socket.try_clone()?;
        let thread = thread::Builder::new()
            .name("kv-client".into())
            .spawn(move || connection(socket, timeout, &store))?;
        Ok(Self {
            socket: control,
            thread,
        })
    }

    fn join(self) {
        match self.thread.join() {
            Ok(Ok(())) => {}
            Ok(Err(e))
                if matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionReset
                        | io::ErrorKind::BrokenPipe
                        | io::ErrorKind::UnexpectedEof
                        | io::ErrorKind::TimedOut
                        | io::ErrorKind::WouldBlock
                ) => {}
            Ok(Err(e)) => eprintln!("connection: {e}"),
            Err(_) => eprintln!("connection worker panicked"),
        }
    }
}

fn connection(socket: TcpStream, timeout: Duration, store: &Store) -> io::Result<()> {
    let mut wire = BufReader::with_capacity(
        4096,
        Socket {
            socket,
            deadline: Instant::now(),
        },
    );
    while !store.is_stopping() {
        wire.get_mut().reset(timeout)?;
        let mut decoder = store.decoder();
        let (reply, close) = loop {
            if store.is_stopping() {
                return Ok(());
            }
            wire.get_ref().time_left()?;
            let read = match wire.read(decoder.read_target()) {
                Ok(read) => read,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if read == 0 {
                if store.is_stopping() {
                    return Ok(());
                }
                let Some(error) = decoder.eof() else {
                    return Ok(());
                };
                drop(decoder);
                break (Reply::Error(error.reason.into()), error.close);
            }
            match decoder.advance(read) {
                Ok(None) => {}
                Ok(Some(Command::Get { key })) => {
                    drop(decoder);
                    if store.is_stopping() {
                        return Ok(());
                    }
                    break (
                        store
                            .get(&key)
                            .map_or_else(|reason| Reply::Error(reason.into()), Reply::Value),
                        false,
                    );
                }
                Ok(Some(Command::Set { key, value })) => {
                    let (tx, rx) = mpsc::sync_channel(1);
                    let result =
                        match store.try_set(key, value, decoder.into_reservation(), move |result| {
                            let _ = tx.send(result);
                        }) {
                            Ok(()) => rx.recv().unwrap_or(Err(WriteError::OutcomeUnknown)),
                            Err(reason) => Err(reason.into()),
                        };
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
        let start = Instant::now();
        let result = send(socket, &reply);
        store.record_socket_output(start);
        result?;
        if close {
            break;
        }
    }
    Ok(())
}

fn send(out: &mut impl Write, reply: &Reply) -> io::Result<()> {
    out.write_all(&reply.header())?;
    if let Some(bytes) = reply.body() {
        out.write_all(bytes)?;
        out.write_all(b"\r\n")?;
    }
    Ok(())
}

struct Socket {
    socket: TcpStream,
    deadline: Instant,
}

impl Socket {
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

impl Read for Socket {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        self.socket.set_read_timeout(Some(self.time_left()?))?;
        self.socket.read(bytes)
    }
}
impl Write for Socket {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.socket.set_write_timeout(Some(self.time_left()?))?;
        self.socket.write(bytes)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.socket.flush()
    }
}
