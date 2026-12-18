use std::future::Future;
use std::pin::Pin;
use std::task::{Context};

use crate::waker::{create_slot_waker, schedule_slot};

pub type BoxedTask = Pin<Box<dyn Future<Output = ()>>>;

pub struct ConnectionSlot {
    pub task: Option<BoxedTask>,
}

pub struct ConnectionSlab {
    slots: Vec<ConnectionSlot>,
}

impl ConnectionSlab {
    pub fn new(capacity: usize) -> Self {
        let slots = (0..capacity).map(|_| ConnectionSlot { task: None }).collect();
        Self { slots }
    }

    /// Installs a task into `slot_idx` and schedules it for its initial poll.
    pub fn spawn_at<F>(&mut self, slot_idx: usize, fut: F)
    where
        F: Future<Output = ()> + 'static,
    {
        self.slots[slot_idx].task = Some(Box::pin(fut));
        schedule_slot(slot_idx);
    }

    /// Polls a single ready slot using its direct-index `Waker`.
    #[inline]
    pub fn poll_slot(&mut self, slot_idx: usize) {
        if let Some(mut task) = self.slots[slot_idx].task.take() {
            let waker = create_slot_waker(slot_idx);
            let mut cx = Context::from_waker(&waker);
            if task.as_mut().poll(&mut cx).is_pending() {
                self.slots[slot_idx].task = Some(task);
            }
        }
    }
}