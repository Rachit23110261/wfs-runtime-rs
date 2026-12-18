use std::future::poll_fn;
use std::io;
use std::task::Poll;

use smoltcp::iface::SocketHandle;
use smoltcp::socket::tcp::{Socket as TcpSocket, State};

use crate::reactor::{with_reactor};

pub struct AsyncTcpStream{
    handle: SocketHandle,
    port: u16,
}

impl AsyncTcpStream {
    pub fn new(handle: SocketHandle, port: u16) -> Self {
        Self { handle, port }
    }

    pub async fn read(&mut self, buf: &mut [u8])-> io::Result<usize>{
        let handle = self.handle;
        let port = self.port;

        poll_fn(|cx| {
            with_reactor(|reactor|{
                let socket = reactor.sockets.get_mut::<TcpSocket>(handle);
                if socket.can_recv() {
                    let n = socket.recv_slice(buf).unwrap_or(0);
                    return Poll::Ready(Ok(n));
                }

                match socket.state() {
                    // Peer sent FIN or socket closed -> signal EOF (0 bytes) and recycle listener
                    State::CloseWait | State::Closing | State::LastAck | State::TimeWait | State::Closed => {
                        socket.abort();
                        socket.listen(port).ok();
                        reactor.tx_dirty = true;
                        Poll::Ready(Ok(0))
                    }
                    // Still listening or waiting for data -> register waker and suspend
                    _ => {
                        socket.register_recv_waker(cx.waker());
                        Poll::Pending
                    }
                }

            })
        }).await
    }

    pub async fn write_all(&mut self, mut data: &[u8]) -> io::Result<()> {
        let handle = self.handle;
        poll_fn(|cx| {
            with_reactor(|reactor| {
                let socket = reactor.sockets.get_mut::<TcpSocket>(handle);

                while !data.is_empty() {
                    if !socket.may_send() {
                        return Poll::Ready(Err(io::Error::new(
                            io::ErrorKind::BrokenPipe,
                            "socket closed before write completed",
                        )));
                    }

                    if socket.can_send() {
                        let sent = socket.send_slice(data).unwrap_or(0);
                        if sent > 0 {
                            data = &data[sent..];
                            reactor.tx_dirty = true;
                            continue;
                        }
                    }

                    socket.register_send_waker(cx.waker());
                    return Poll::Pending;
                }

                Poll::Ready(Ok(()))
            })
        })
        .await
    }
}