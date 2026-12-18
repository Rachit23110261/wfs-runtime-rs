use std::cell::Cell;
use std::os::fd::{AsRawFd, RawFd};

use smoltcp::iface::{Config, Interface, SocketHandle, SocketSet, SocketStorage};
use smoltcp::phy::{ Medium, TunTapInterface, wait as phy_wait};
use smoltcp::socket::tcp::{Socket as TcpSocket, SocketBuffer as TcpSocketBuffer, State};
use smoltcp::time::Instant;
use smoltcp::wire::{EthernetAddress, IpAddress, IpCidr, HardwareAddress};

use crate::waker::schedule_slot;
thread_local! {
    static ACTIVE_REACTOR: Cell<*mut Reactor<'static>> = const { Cell::new(std::ptr::null_mut()) };
}
pub struct Reactor<'a> {
    // The reactor is responsible for managing the wake queue and scheduling tasks.
    pub device: TunTapInterface,
    pub fd: RawFd,
    pub iface: Interface,
    pub sockets: SocketSet<'a>,
    pub handles: Vec<SocketHandle>,
    pub port: u16,
    pub tx_dirty: bool,
}

#[inline]
// This function is used to access the active reactor instance.
// It takes a closure `f` that operates on a mutable reference to the reactor.
// The closure is executed within the context of the active reactor,
// allowing safe access to its state and methods.
pub fn with_reactor<R>(f: impl FnOnce(&mut Reactor<'_>) -> R) ->R {
    ACTIVE_REACTOR.with(|cell| {
        let ptr = cell.get();
        assert!(!ptr.is_null(), "No active reactor found. Did you forget to call `with_reactor`?");
        let reactor = unsafe { &mut *(ptr as *mut Reactor<'_>) };
        f(reactor)
    })
}
impl<'a> Reactor<'a> { 
    pub fn new( tap_name: &str,
        mac: [u8; 6],
        ip: [u8; 4],
        prefix_len: u8,
        port: u16,
        max_conns: usize,
        storage: &'a mut [SocketStorage<'a>],
    ) -> Self {
        let mut device = TunTapInterface::new(tap_name, Medium::Ethernet)
            .expect("Failed to open tap0. Did you run `sudo ip tuntap add name tap0 mode tap`?");
        let fd = device.as_raw_fd();
        let mut config = Config::new(HardwareAddress::Ethernet(EthernetAddress(mac)));
        config.random_seed = 0x1234_5678;
        let mut iface = Interface::new(config, &mut device, Instant::now());
        iface.update_ip_addrs(|addrs| {
            addrs
                .push(IpCidr::new(
                    IpAddress::v4(ip[0], ip[1], ip[2], ip[3]),
                    prefix_len,
                ))
                .unwrap();
        });
        let mut sockets = SocketSet::new(storage);
        let mut handles = Vec::with_capacity(max_conns);

        for _i in 0..max_conns {
            let rx_buf = TcpSocketBuffer::new(vec![0; 16 * 1024]);
            let tx_buf = TcpSocketBuffer::new(vec![0; 16 * 1024]);
            let mut socket = TcpSocket::new(rx_buf, tx_buf);
            socket.set_nagle_enabled(false); // Low-latency echo (equivalent to TCP_NODELAY)
            socket.listen(port).unwrap();
            handles.push(sockets.add(socket));
        }
        Self {
            device,
            fd,
            iface,
            sockets,
            handles,
            port,
            tx_dirty: false,
        }
    }

#[inline]
pub fn poll_ingress(&mut self) {
    let now = Instant::now();
    while self.iface.poll(now, &mut self.device, &mut self.sockets) {}

    for (slot_idx, &handle) in self.handles.iter().enumerate() {
        let socket = self.sockets.get_mut::<TcpSocket>(handle);
        let state = socket.state();

        // Re-arm closed/terminated sockets immediately so they accept future SYNs
        if state == State::Closed || state == State::TimeWait {
            socket.abort();
            socket.listen(self.port).ok();
            schedule_slot(slot_idx);
            continue;
        }

        // Wake the slot's Future if RX data arrived, peer closed (CloseWait), or TX freed up
        if socket.can_recv() || state == State::CloseWait || socket.can_send() {
            schedule_slot(slot_idx);
        }
    }
}

#[inline]
// Flushes any pending egress packets to the network interface if there are dirty TX buffers.
pub fn flush_egress(&mut self) {
    if self.tx_dirty {
        let now = Instant::now();
        while self.iface.poll(now, &mut self.device, &mut self.sockets) {}
        self.tx_dirty = false;
    }
}

/// Parks cleanly via Linux poll() until tap0 has new packets or a TCP timer expires.
#[inline]
pub fn park(&mut self) {
    let now = Instant::now();
    let delay = self.iface.poll_delay(now, &self.sockets);
    phy_wait(self.fd, delay).ok();
}

/// Binds this Reactor to the current thread while executing `f`.
#[inline]
pub fn enter_scope<R>(&mut self, f: impl FnOnce() -> R) -> R {
    ACTIVE_REACTOR.with(|cell| {
        let prev = cell.get();
        cell.set(self as *mut Reactor<'_> as *mut Reactor<'static>);
        let res = f();
        cell.set(prev);
        res
    })
}

}