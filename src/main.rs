mod executor;
mod net;
mod reactor;
mod slab;
mod waker;

use smoltcp::iface::SocketStorage;

use crate::executor::Executor;
use crate::net::AsyncTcpStream;
use crate::reactor::Reactor;
use crate::slab::ConnectionSlab;
use crate::waker::init_wake_queue;

const MAX_CONNS: usize = 64;
const PORT: u16 = 9000;

/// Per-slot persistent async echo handler.
/// Loops across consecutive client connections on the same pre-allocated socket slot.
async fn echo_worker(mut stream: AsyncTcpStream) {
    let mut buf = [0u8; 4096];
    loop {
        match stream.read(&mut buf).await {
            Ok(0) => {
                // Client disconnected (EOF); stream already re-armed listen(PORT),
                // so simply continue awaiting the next client on this slot.
                continue;
            }
            Ok(n) => {
                if stream.write_all(&buf[..n]).await.is_err() {
                    continue;
                }
            }
            Err(_) => {
                continue;
            }
        }
    }
}

fn main() {
    // 1. Pre-allocate the thread-local direct-index wake queue
    init_wake_queue(MAX_CONNS);

    // 2. Pre-allocate socket storage on the heap (zero malloc in the hot loop)
    let mut socket_storage: Vec<SocketStorage> = (0..MAX_CONNS)
        .map(|_| SocketStorage::EMPTY)
        .collect();

    // 3. Initialize the Reactor (owns tap0, Interface, SocketSet, and listener pool)
    let mut reactor = Reactor::new(
        "tap0",
        [0x02, 0x00, 0x00, 0x00, 0x00, 0x01],
        [192, 168, 69, 1],
        24,
        PORT,
        MAX_CONNS,
        &mut socket_storage[..],
    );

    // 4. Populate the ConnectionSlab with one async echo_worker per socket slot
    let mut slab = ConnectionSlab::new(MAX_CONNS);
    for (slot_idx, &handle) in reactor.handles.iter().enumerate() {
        let stream = AsyncTcpStream::new(handle, PORT);
        slab.spawn_at(slot_idx, echo_worker(stream));
    }

    println!(
        "WFSRuntime Phase 2 (Slab + RawWaker Executor) listening on 192.168.69.1:{PORT}"
    );

    // 5. Run the single-threaded ready-queue executor forever
    let mut executor = Executor::new();
    executor.run_forever(&mut reactor, &mut slab);
}