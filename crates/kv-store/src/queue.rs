use crate::support::Metrics;
use std::{
    collections::VecDeque,
    sync::{
        Arc, Condvar, Mutex,
        atomic::Ordering::Relaxed,
        mpsc::{self, RecvTimeoutError, TryRecvError, TrySendError},
    },
    time::Duration,
};

pub(crate) enum Sender<T> {
    Channel(mpsc::SyncSender<T>),
    Condvar(Arc<CondQueue<T>>),
}

pub(crate) enum Receiver<T> {
    Channel(mpsc::Receiver<T>),
    Condvar(Arc<CondQueue<T>>),
}

pub(crate) struct CondQueue<T> {
    state: Mutex<State<T>>,
    ready: Condvar,
    capacity: usize,
    metrics: Arc<Metrics>,
}

struct State<T> {
    queue: VecDeque<T>,
    sender_open: bool,
    receiver_open: bool,
}

pub(crate) fn bounded<T>(
    capacity: usize,
    condvar: bool,
    metrics: Arc<Metrics>,
) -> (Sender<T>, Receiver<T>) {
    if condvar {
        let queue = Arc::new(CondQueue {
            state: Mutex::new(State {
                queue: VecDeque::with_capacity(capacity),
                sender_open: true,
                receiver_open: true,
            }),
            ready: Condvar::new(),
            capacity,
            metrics,
        });
        (Sender::Condvar(queue.clone()), Receiver::Condvar(queue))
    } else {
        let (tx, rx) = mpsc::sync_channel(capacity);
        (Sender::Channel(tx), Receiver::Channel(rx))
    }
}

impl<T> Sender<T> {
    pub(crate) fn try_send(&self, value: T) -> Result<(), TrySendError<T>> {
        match self {
            Self::Channel(tx) => tx.try_send(value),
            Self::Condvar(q) => {
                let Ok(mut state) = q.state.lock() else {
                    return Err(TrySendError::Disconnected(value));
                };
                if !state.receiver_open {
                    return Err(TrySendError::Disconnected(value));
                }
                if state.queue.len() == q.capacity {
                    return Err(TrySendError::Full(value));
                }
                state.queue.push_back(value);
                q.metrics
                    .condvar_queue_peak_items
                    .fetch_max(state.queue.len() as u64, Relaxed);
                q.metrics.condvar_queue_notifications.fetch_add(1, Relaxed);
                q.ready.notify_one();
                Ok(())
            }
        }
    }
}

impl<T> Drop for Sender<T> {
    fn drop(&mut self) {
        if let Self::Condvar(q) = self {
            q.state
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .sender_open = false;
            q.ready.notify_all();
        }
    }
}

impl<T> Receiver<T> {
    pub(crate) fn try_recv(&self) -> Result<T, TryRecvError> {
        match self {
            Self::Channel(rx) => rx.try_recv(),
            Self::Condvar(q) => {
                let mut state = q.state.lock().map_err(|_| TryRecvError::Disconnected)?;
                state.queue.pop_front().ok_or(if state.sender_open {
                    TryRecvError::Empty
                } else {
                    TryRecvError::Disconnected
                })
            }
        }
    }

    pub(crate) fn recv_timeout(&self, time: Duration) -> Result<T, RecvTimeoutError> {
        match self {
            Self::Channel(rx) => rx.recv_timeout(time),
            Self::Condvar(q) => {
                let state = q.state.lock().map_err(|_| RecvTimeoutError::Disconnected)?;
                let (mut state, _) = q
                    .ready
                    .wait_timeout_while(state, time, |s| s.sender_open && s.queue.is_empty())
                    .map_err(|_| RecvTimeoutError::Disconnected)?;
                state.queue.pop_front().ok_or(if state.sender_open {
                    RecvTimeoutError::Timeout
                } else {
                    RecvTimeoutError::Disconnected
                })
            }
        }
    }
}

impl<T> Drop for Receiver<T> {
    fn drop(&mut self) {
        if let Self::Condvar(q) = self {
            let pending = {
                let mut state = q.state.lock().unwrap_or_else(|p| p.into_inner());
                state.receiver_open = false;
                std::mem::take(&mut state.queue)
            };
            drop(pending);
        }
    }
}
