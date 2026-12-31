//! A UDP socket for quinn that wakes up only for what arrives.
//!
//! The one of quinn also waits until it can write. As Linux reports that after every
//! packet that has left, half of all wake-ups were for nothing.

use quinn::udp::{RecvMeta, Transmit, UdpSocketState};
use quinn::{AsyncTimer, AsyncUdpSocket, Runtime, TokioRuntime, UdpPoller};
use std::io::{self, IoSliceMut};
use std::net::{SocketAddr, UdpSocket};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::task::{Context, Poll, ready};
use std::time::Instant;
use tokio::io::Interest;
use tokio::io::unix::AsyncFd;

#[derive(Debug)]
pub struct LeanRuntime;

impl Runtime for LeanRuntime {
    fn new_timer(&self, t: Instant) -> Pin<Box<dyn AsyncTimer>> {
        TokioRuntime.new_timer(t)
    }

    fn spawn(&self, future: Pin<Box<dyn Future<Output = ()> + Send>>) {
        TokioRuntime.spawn(future);
    }

    fn wrap_udp_socket(&self, socket: UdpSocket) -> io::Result<Arc<dyn AsyncUdpSocket>> {
        Ok(Arc::new(Socket {
            state: UdpSocketState::new((&socket).into())?,
            io: register(socket, Interest::READABLE)?,
            full: AtomicBool::new(false),
        }))
    }

    fn now(&self) -> Instant {
        TokioRuntime.now()
    }
}

// Its replacement needs the very latest tokio. That it is deprecated is about types
// that may change or close their descriptor, which this one does not.
#[allow(deprecated)]
fn register(socket: UdpSocket, interest: Interest) -> io::Result<AsyncFd<UdpSocket>> {
    AsyncFd::with_interest(socket, interest)
}

#[derive(Debug)]
struct Socket {
    io: AsyncFd<UdpSocket>,
    state: UdpSocketState,
    /// The last packet did not fit into the buffer.
    full: AtomicBool,
}

impl AsyncUdpSocket for Socket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(Space {
            socket: self,
            waiting: None,
        })
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        let result = self.state.send(self.io.get_ref().into(), transmit);
        if let Err(e) = &result {
            if e.kind() == io::ErrorKind::WouldBlock {
                self.full.store(true, Relaxed);
            }
        }
        result
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        loop {
            let mut ready = ready!(self.io.poll_read_ready(cx))?;
            match self.state.recv(self.io.get_ref().into(), bufs, meta) {
                Ok(n) => {
                    // There was no more. What arrives now is reported again. A single one
                    // says nothing, as some systems never return several.
                    if n > 1 && n < bufs.len() {
                        ready.clear_ready();
                    }
                    return Poll::Ready(Ok(n));
                }
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => ready.clear_ready(),
                Err(e) => return Poll::Ready(Err(e)),
            }
        }
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.io.get_ref().local_addr()
    }

    fn may_fragment(&self) -> bool {
        self.state.may_fragment()
    }

    fn max_transmit_segments(&self) -> usize {
        self.state.max_gso_segments()
    }

    fn max_receive_segments(&self) -> usize {
        self.state.gro_segments()
    }
}

/// Waits for space in the buffer of a socket, but only if there was none.
#[derive(Debug)]
struct Space {
    socket: Arc<Socket>,
    waiting: Option<AsyncFd<UdpSocket>>,
}

impl UdpPoller for Space {
    fn poll_writable(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        if this.waiting.is_none() {
            if !this.socket.full.load(Relaxed) {
                return Poll::Ready(Ok(()));
            }
            // A descriptor can only be waited for once, so this is another one.
            let socket = this.socket.io.get_ref().try_clone()?;
            this.waiting = Some(register(socket, Interest::WRITABLE)?);
        }
        let waiting = this.waiting.as_ref().expect("just set");
        ready!(waiting.poll_write_ready(cx))?.retain_ready();
        this.waiting = None;
        this.socket.full.store(false, Relaxed);
        Poll::Ready(Ok(()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::poll_fn;
    use std::time::Duration;

    /// Small buffers and nobody who reads: a sender has to wait, and to go on later.
    #[test]
    fn waits_for_space_and_goes_on() {
        let runtime = crate::session::runtime().unwrap();
        runtime.block_on(async {
            let (a, b) = std::os::unix::net::UnixDatagram::pair().unwrap();
            a.set_nonblocking(true).unwrap();
            // UDP on one machine never blocks, so this is not UDP.
            let a = UdpSocket::from(std::os::fd::OwnedFd::from(a));
            let socket = Arc::new(Socket {
                state: UdpSocketState::new((&UdpSocket::bind("127.0.0.1:0").unwrap()).into())
                    .unwrap(),
                io: register(a, Interest::READABLE).unwrap(),
                full: AtomicBool::new(false),
            });
            let mut space = socket.clone().create_io_poller();
            poll_fn(|cx| space.as_mut().poll_writable(cx))
                .await
                .unwrap();
            while send(socket.io.get_ref()).is_ok() {}
            socket.full.store(true, Relaxed);
            let mut wait = std::pin::pin!(poll_fn(|cx| space.as_mut().poll_writable(cx)));
            let early = tokio::time::timeout(Duration::from_millis(50), &mut wait).await;
            assert!(early.is_err());
            let mut buf = [0; 2000];
            b.set_nonblocking(true).unwrap();
            while b.recv(&mut buf).is_ok() {}
            let later = tokio::time::timeout(Duration::from_secs(5), wait).await;
            later.unwrap().unwrap();
            assert!(!socket.full.load(Relaxed));
        });
    }

    fn send(socket: &UdpSocket) -> io::Result<()> {
        use std::os::fd::AsRawFd;
        let data = [0u8; 1000];
        // SAFETY: a valid descriptor and buffer.
        match unsafe { libc::send(socket.as_raw_fd(), data.as_ptr().cast(), data.len(), 0) } {
            -1 => Err(io::Error::last_os_error()),
            _ => Ok(()),
        }
    }
}
