use super::{Experiment, Settings, line};
use kv_store::{
    Command, DecodeError, Decoder, Key, RawCommand, RawDecoder, Rejection, Reply, RequestId,
    Reservation, Store, Value, WireLimits, WriteError,
};
use std::{io, time::Duration};
use tokio::{
    io::{AsyncBufRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpStream,
    sync::{oneshot, watch},
    task::{JoinError, JoinSet},
    time::{Instant, timeout_at},
};

const PIPELINE: usize = 16;

pub(super) async fn run(
    mut socket: TcpStream,
    connection: u64,
    settings: Settings,
    store: Store,
    mut stopped: watch::Receiver<bool>,
) -> io::Result<()> {
    let (reader, mut writer) = socket.split();
    let mut input = BufReader::with_capacity(4096, reader);
    let mut pending = JoinSet::new();
    let mut request = 0u64;

    let read_result = 'requests: loop {
        if store.is_stopping() {
            break Ok(());
        }
        if pending.len() == PIPELINE {
            if let Some(reply) = pending.join_next().await {
                send(&mut writer, &join_reply(reply)?, &store, settings).await?;
            }
            continue;
        }
        request = request
            .checked_add(1)
            .ok_or_else(|| io::Error::other("request IDs exhausted"))?;
        let id = RequestId {
            connection,
            request,
        };
        let deadline = deadline(Instant::now(), settings.timeout)?;
        let next = timeout_at(deadline, read(&mut input, id, &store, settings, deadline));
        tokio::pin!(next);
        // Keep the same read future across reply writes. Otherwise, sending a
        // reply could discard a partially consumed frame.
        let frame = loop {
            tokio::select! {
                biased;
                _ = stopped.changed() => break 'requests Ok(()),
                Some(reply) = pending.join_next(), if !pending.is_empty() => {
                    send(&mut writer, &join_reply(reply)?, &store, settings).await?;
                }
                frame = &mut next => match frame {
                    Ok(Ok(Some(frame))) => break frame,
                    Ok(Ok(None)) => break 'requests Ok(()),
                    Ok(Err(error)) => break 'requests Err(error),
                    Err(_) => break 'requests Err(io::ErrorKind::TimedOut.into()),
                },
            }
        };

        let (reply, close) = match frame {
            Ok((arguments, reservation)) => {
                if store.is_stopping() {
                    break Ok(());
                }
                (
                    dispatch(arguments, reservation, &store, id, settings.limits),
                    false,
                )
            }
            Err(error) => (
                Completion::Ready(Reply::Error(error.reason.into())),
                error.close,
            ),
        };
        if settings.experiment == Experiment::Concurrent {
            // SET has already entered the shared queue; only its completion
            // is pending. The next GET may see old data and reply first.
            pending.spawn(reply.finish());
        } else {
            // This is the fence: do not read or dispatch the next command, or
            // send its reply, until this command has completed and replied.
            send(&mut writer, &reply.finish().await, &store, settings).await?;
        }
        if close {
            break Ok(());
        }
    };

    // EOF/timeout/shutdown stops input, not admitted SET completion.
    while let Some(reply) = pending.join_next().await {
        send(&mut writer, &join_reply(reply)?, &store, settings).await?;
    }
    read_result
}

fn join_reply(reply: Result<Reply, JoinError>) -> io::Result<Reply> {
    reply.map_err(io::Error::other)
}

fn deadline(start: Instant, limit: Duration) -> io::Result<Instant> {
    start
        .checked_add(limit)
        .ok_or_else(|| io::Error::other("deadline overflow"))
}

type Frame = Result<(Arguments, Reservation), DecodeError>;

enum Arguments {
    Typed(Command),
    Raw(RawCommand),
}

impl Arguments {
    fn validate(self, limits: WireLimits) -> Result<Command, Rejection> {
        Ok(match self {
            Self::Typed(command) => command,
            Self::Raw(RawCommand::Get { key }) => Command::Get {
                key: Key::new(key)?,
            },
            Self::Raw(RawCommand::Set { key, value }) => {
                if key.len() > limits.key || value.len() > limits.value {
                    return Err(Rejection::TooLarge);
                }
                Command::Set {
                    key: Key::new(key)?,
                    value: Value::new(value)?,
                }
            }
        })
    }
}

async fn read(
    input: &mut (impl AsyncBufRead + Unpin),
    id: RequestId,
    store: &Store,
    settings: Settings,
    deadline: Instant,
) -> io::Result<Option<Frame>> {
    let mut resp = match settings.experiment {
        Experiment::Line => {
            return Ok(line::read(input, store, settings.limits, deadline)
                .await?
                .map(|result| result.map(|(command, lease)| (Arguments::Typed(command), lease))));
        }
        Experiment::Raw => Resp::Raw(store.raw_decoder(id)),
        _ => Resp::Typed(store.decoder(id)),
    };
    loop {
        if store.is_stopping() {
            return Ok(None);
        }
        if Instant::now() >= deadline {
            return Err(io::ErrorKind::TimedOut.into());
        }
        let count = match input.read(resp.read_target()).await {
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            result => result?,
        };
        if count == 0 {
            return Ok(if store.is_stopping() {
                None
            } else {
                resp.eof().map(Err)
            });
        }
        match resp.advance(count) {
            Ok(None) => {}
            Ok(Some(command)) => return Ok(Some(Ok((command, resp.into_reservation())))),
            Err(error) => return Ok(Some(Err(error))),
        }
    }
}

enum Resp {
    Typed(Decoder),
    Raw(RawDecoder),
}

impl Resp {
    fn read_target(&mut self) -> &mut [u8] {
        match self {
            Self::Typed(decoder) => decoder.read_target(),
            Self::Raw(decoder) => decoder.read_target(),
        }
    }

    fn advance(&mut self, count: usize) -> Result<Option<Arguments>, DecodeError> {
        match self {
            Self::Typed(decoder) => Ok(decoder.advance(count)?.map(Arguments::Typed)),
            Self::Raw(decoder) => Ok(decoder.advance(count)?.map(Arguments::Raw)),
        }
    }

    fn eof(&mut self) -> Option<DecodeError> {
        match self {
            Self::Typed(decoder) => decoder.eof(),
            Self::Raw(decoder) => decoder.eof(),
        }
    }

    fn into_reservation(self) -> Reservation {
        match self {
            Self::Typed(decoder) => decoder.into_reservation(),
            Self::Raw(decoder) => decoder.into_reservation(),
        }
    }
}

fn dispatch(
    arguments: Arguments,
    reservation: Reservation,
    store: &Store,
    id: RequestId,
    limits: WireLimits,
) -> Completion {
    match arguments.validate(limits) {
        Ok(Command::Get { key }) => {
            drop(reservation);
            Completion::Ready(
                store
                    .get(&key)
                    .map_or_else(|reason| Reply::Error(reason.into()), Reply::Value),
            )
        }
        Ok(Command::Set { key, value }) => {
            let (tx, rx) = oneshot::channel();
            match store.try_set(id, key, value, reservation, move |result| {
                let _ = tx.send(result);
            }) {
                Ok(()) => Completion::Set(rx),
                Err(reason) => Completion::Ready(Reply::Error(reason.into())),
            }
        }
        Err(reason) => {
            store.record_transport_rejection(reason);
            Completion::Ready(Reply::Error(reason.into()))
        }
    }
}

enum Completion {
    Ready(Reply),
    Set(oneshot::Receiver<Result<(), WriteError>>),
}

impl Completion {
    async fn finish(self) -> Reply {
        match self {
            Self::Ready(reply) => reply,
            Self::Set(rx) => rx
                .await
                .unwrap_or(Err(WriteError::OutcomeUnknown))
                .map_or_else(Reply::Error, |()| Reply::Ok),
        }
    }
}

async fn send(
    socket: &mut (impl AsyncWrite + Unpin),
    reply: &Reply,
    store: &Store,
    settings: Settings,
) -> io::Result<()> {
    let start = std::time::Instant::now();
    let end = deadline(Instant::from_std(start), settings.timeout)?;
    let write = async {
        if settings.experiment == Experiment::GenericError && matches!(reply, Reply::Error(_)) {
            return socket.write_all(b"-ERR FAILURE\r\n").await;
        }
        socket.write_all(&reply.header()).await?;
        if let Some(body) = reply.body() {
            socket.write_all(body).await?;
            socket.write_all(b"\r\n").await?;
        }
        Ok(())
    };
    let result = timeout_at(end, write).await;
    store.record_socket_output(start);
    result.map_err(|_| io::ErrorKind::TimedOut)?
}
