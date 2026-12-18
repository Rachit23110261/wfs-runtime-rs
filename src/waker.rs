use std::collections::VecDeque;
use std::cell::RefCell;
use std::task::{RawWaker, RawWakerVTable, Waker};

const MAX_SLOTS: usize = 256;
struct WakeState{
  deque : VecDeque<usize>,
  in_queue : [bool; MAX_SLOTS],
}
impl WakeState {
    const fn new() -> Self {
        Self {
            deque: VecDeque::new(),
            in_queue: [false; MAX_SLOTS],
        }
    }
}
thread_local! {
    // A thread-local wake queue for managing wake-up signals for tasks.
    static WAKE_STATE: RefCell<WakeState> = RefCell::new(WakeState::new());
}
pub fn init_wake_queue(capacity: usize){
    WAKE_STATE.with(|state| {
        let mut s = state.borrow_mut();
        let cap = s.deque.capacity();
        if cap < capacity {
            s.deque.reserve(capacity - cap);
        }
    });
}

#[inline]
pub fn pop_ready_slot() -> Option<usize> {
    WAKE_STATE.with(|state| {
        let mut s = state.borrow_mut();
        if let Some(slot) = s.deque.pop_front() {
            s.in_queue[slot] = false;
            return Some(slot);
        }
        None
    })
}

#[inline]
pub fn schedule_slot(slot_idx: usize) {
    WAKE_STATE.with(|state| {
        let mut s = state.borrow_mut();
        if slot_idx < MAX_SLOTS && !s.in_queue[slot_idx] {
            s.in_queue[slot_idx] = true;
            s.deque.push_back(slot_idx);
        }
    });
}

static VTABLE: RawWakerVTable = RawWakerVTable::new(
    // clone: simply copy the integer pointer
    |data| RawWaker::new(data, &VTABLE),
    // wake (by value): schedule slot index
    |data| schedule_slot(data as usize),
    // wake_by_ref: schedule slot index
    |data| schedule_slot(data as usize),
    // drop: no-op because `data` is a raw integer, not a heap pointer
    |_| {},
);

/// Builds a zero-allocation `Waker` carrying `slot_idx` inside its data pointer.
#[inline]
pub fn create_slot_waker(slot_idx: usize) -> Waker {
    let raw = RawWaker::new(slot_idx as *const (), &VTABLE);
    unsafe { Waker::from_raw(raw) }
}