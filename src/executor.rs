use std::time::{Duration, Instant};

use crate::reactor::Reactor;
use crate::slab::ConnectionSlab;
use crate::waker::pop_ready_slot;

/// How long to busy-spin using RDTSC before falling back to `phy_wait` (syscall).
/// 50 µs catches nearly all burst/inter-packet arrivals in steady-state benchmarks
/// while still sleeping to 0% CPU when truly idle.
const SPIN_BUDGET_US: u64 = 50;

#[inline(always)]
fn read_tsc() -> u64 {
    #[cfg(target_arch = "x86_64")]
    unsafe {
        std::arch::x86_64::_rdtsc()
    }
    #[cfg(not(target_arch = "x86_64"))]
    {
        // Fallback for non-x86_64 targets
        0
    }
}

/// Calibrates CPU TSC ticks per microsecond once at startup.
fn calibrate_tsc_per_us() -> u64 {
    let start_tsc = read_tsc();
    let start_time = Instant::now();
    std::thread::sleep(Duration::from_millis(10));
    let elapsed_us = start_time.elapsed().as_micros().max(1) as u64;
    let delta_tsc = read_tsc().saturating_sub(start_tsc);
    (delta_tsc / elapsed_us).max(1)
}

pub struct Executor {
    spin_budget_cycles: u64,
}

impl Executor {
    pub fn new() -> Self {
        let tsc_per_us = calibrate_tsc_per_us();
        let spin_budget_cycles = tsc_per_us * SPIN_BUDGET_US;
        println!(
            "Phase 3 RDTSC calibrated: {} cycles/µs | spin budget: {} µs ({} cycles)",
            tsc_per_us, SPIN_BUDGET_US, spin_budget_cycles
        );
        Self { spin_budget_cycles }
    }

    pub fn run_forever(&mut self, reactor: &mut Reactor<'_>, slab: &mut ConnectionSlab) -> ! {
        let mut last_active_tsc = read_tsc();

        loop {
            // 1. Ingest packets from tap0 and enqueue newly ready slot indices
            reactor.poll_ingress();

            // 2. Drain the O(1) ready queue, polling only active connection Futures
            let mut ran_any = false;
            reactor.enter_scope(|| {
                while let Some(slot_idx) = pop_ready_slot() {
                    ran_any = true;
                    slab.poll_slot(slot_idx);
                }
            });

            // 3. Immediately transmit queued TX frames onto tap0
            if reactor.tx_dirty {
                reactor.flush_egress();
                last_active_tsc = read_tsc();
            } else if ran_any {
                last_active_tsc = read_tsc();
            } else {
                // 4. Adaptive Spin-to-Park:
                //    Spin with PAUSE while within budget; park via phy_wait only when idle.
                let now_tsc = read_tsc();
                if now_tsc.saturating_sub(last_active_tsc) < self.spin_budget_cycles {
                    std::hint::spin_loop();
                } else {
                    reactor.park();
                    // Reset spin window right after waking from a kernel interrupt
                    last_active_tsc = read_tsc();
                }
            }
        }
    }
}