use std::{
    collections::VecDeque,
    sync::{Mutex, MutexGuard},
};

use tokio::sync::Notify;

/// An unbounded queue whose writer never waits, read by `pop` until it is closed and drained.
///
/// The transfers that feed these queues must never be held up by an app that reads slowly or
/// not at all, so each user bounds the queue by what it pushes (see [`Mailbox::push_with`])
/// rather than by making the writer wait. Never panics, so it is safe to close from `Drop`.
pub(super) struct Mailbox<T> {
    state: Mutex<State<T>>,
    ready: Notify,
}

struct State<T> {
    items: VecDeque<T>,
    closed: bool,
}

impl<T> Mailbox<T> {
    pub(super) fn new() -> Self {
        Self {
            state: Mutex::new(State {
                items: VecDeque::new(),
                closed: false,
            }),
            ready: Notify::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Changes the waiting items under the lock, then wakes a reader. Lets a caller replace or
    /// drop an item instead of appending one.
    pub(super) fn push_with(&self, update: impl FnOnce(&mut VecDeque<T>)) {
        update(&mut self.lock().items);
        self.ready.notify_one();
    }

    pub(super) fn push(&self, item: T) {
        self.push_with(|items| items.push_back(item));
    }

    /// Discards items nobody read.
    pub(super) fn clear(&self) {
        self.lock().items.clear();
    }

    /// Ends the stream: once the backlog is read, `pop` returns `None`.
    pub(super) fn close(&self) {
        self.lock().closed = true;
        self.ready.notify_one();
    }

    pub(super) async fn pop(&self) -> Option<T> {
        loop {
            {
                let mut state = self.lock();
                if let Some(item) = state.items.pop_front() {
                    return Some(item);
                }
                if state.closed {
                    // Pass the wake-up on to any other waiting reader.
                    self.ready.notify_one();
                    return None;
                }
            }
            self.ready.notified().await;
        }
    }
}

/// Closes a mailbox when dropped, so readers see the end of the stream however the task that
/// fills it ends, including by being aborted.
pub(super) struct CloseOnDrop<T>(pub(super) std::sync::Arc<Mailbox<T>>);

impl<T> Drop for CloseOnDrop<T> {
    fn drop(&mut self) {
        self.0.close();
    }
}
