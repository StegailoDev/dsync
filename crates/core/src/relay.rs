//! QUIC over a byte stream, used when UDP to the remote host is blocked or
//! slow.
//!
//! [`PipeSocket`] implements quinn's socket abstraction on top of an SSH
//! session's stdin/stdout or a TCP connection: each datagram is framed as `[u32 LE length][bytes]`.
//! Backpressure is real (a full pipe makes `try_send` return `WouldBlock`), so
//! nothing is ever dropped, and since the pipe has no MTU, datagrams are much
//! larger than on a physical network.

use quinn::udp::{RecvMeta, Transmit};
use quinn::{AsyncUdpSocket, UdpPoller};
use std::fmt;
use std::future::Future;
use std::io::{self, BufWriter, IoSliceMut, Read, Write};
use std::net::{IpAddr, Ipv4Addr, Shutdown, SocketAddr, TcpStream};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::sync::mpsc;

/// Datagram size used inside the tunnel. (quinn 0.11 stops sending at
/// 16 KiB initial MTUs; 8 KiB is reliable and already cuts per-packet
/// overhead by ~6x.)
pub const TUNNEL_MTU: u16 = 8192;
const MAX_DATAGRAM: usize = 2 * TUNNEL_MTU as usize;
/// Datagrams waiting in each direction.
const QUEUE: usize = 64;

pub struct PipeSocket {
    local: SocketAddr,
    peer: SocketAddr,
    tx: mpsc::Sender<Vec<u8>>,
    rx: Mutex<mpsc::Receiver<Vec<u8>>>,
}

impl fmt::Debug for PipeSocket {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PipeSocket")
            .field("peer", &self.peer)
            .finish()
    }
}

impl PipeSocket {
    /// Wraps a reader/writer pair. `local` and `peer` are placeholder
    /// addresses that only need to differ between the two ends.
    pub fn new(
        reader: impl Read + Send + 'static,
        writer: impl Write + Send + 'static,
        local: SocketAddr,
        peer: SocketAddr,
    ) -> io::Result<Arc<Self>> {
        let (out_tx, out_rx) = mpsc::channel::<Vec<u8>>(QUEUE);
        let (in_tx, in_rx) = mpsc::channel::<Vec<u8>>(QUEUE);
        std::thread::Builder::new()
            .name("dsync-pipe-out".into())
            .spawn(move || pump_out(out_rx, writer))?;
        std::thread::Builder::new()
            .name("dsync-pipe-in".into())
            .spawn(move || pump_in(reader, in_tx))?;
        Ok(Arc::new(Self {
            local,
            peer,
            tx: out_tx,
            rx: Mutex::new(in_rx),
        }))
    }
}

/// The end of a pipe over TCP.
pub fn tcp_pipe(
    stream: TcpStream,
    local: SocketAddr,
    peer: SocketAddr,
) -> io::Result<Arc<PipeSocket>> {
    stream.set_nodelay(true)?;
    // QUIC sends keep-alives: after such a silence, the peer is gone.
    stream.set_read_timeout(Some(Duration::from_secs(30)))?;
    let writer = CloseOnDrop(stream.try_clone()?);
    PipeSocket::new(stream, writer, local, peer)
}

/// Ends the thread that reads from the same connection, too.
struct CloseOnDrop(TcpStream);

impl Write for CloseOnDrop {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.0.write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

impl Drop for CloseOnDrop {
    fn drop(&mut self) {
        let _ = self.0.shutdown(Shutdown::Both);
    }
}

fn pump_out(mut rx: mpsc::Receiver<Vec<u8>>, writer: impl Write) {
    let mut out = BufWriter::with_capacity(256 * 1024, writer);
    while let Some(first) = rx.blocking_recv() {
        let mut next = Some(first);
        while let Some(d) = next {
            if out.write_all(&(d.len() as u32).to_le_bytes()).is_err() || out.write_all(&d).is_err()
            {
                return;
            }
            next = rx.try_recv().ok();
        }
        if out.flush().is_err() {
            return;
        }
    }
}

fn pump_in(mut reader: impl Read, tx: mpsc::Sender<Vec<u8>>) {
    let mut len = [0u8; 4];
    loop {
        if reader.read_exact(&mut len).is_err() {
            return;
        }
        let n = u32::from_le_bytes(len) as usize;
        if n > MAX_DATAGRAM {
            return;
        }
        let mut d = vec![0u8; n];
        if reader.read_exact(&mut d).is_err() || tx.blocking_send(d).is_err() {
            return;
        }
    }
}

impl AsyncUdpSocket for PipeSocket {
    fn create_io_poller(self: Arc<Self>) -> Pin<Box<dyn UdpPoller>> {
        Box::pin(PipePoller {
            tx: self.tx.clone(),
            fut: Mutex::new(None),
        })
    }

    fn try_send(&self, transmit: &Transmit<'_>) -> io::Result<()> {
        match self.tx.try_send(transmit.contents.to_vec()) {
            Ok(()) => Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => Err(io::ErrorKind::WouldBlock.into()),
            // Quinn would only stop sending. The connection ends when nothing
            // more can be received either, see `poll_recv`.
            Err(mpsc::error::TrySendError::Closed(_)) => Ok(()),
        }
    }

    fn poll_recv(
        &self,
        cx: &mut Context<'_>,
        bufs: &mut [IoSliceMut<'_>],
        meta: &mut [RecvMeta],
    ) -> Poll<io::Result<usize>> {
        let mut rx = self.rx.lock().expect("pipe lock");
        let mut count = 0;
        while count < bufs.len().min(meta.len()) {
            let next = if count == 0 {
                match rx.poll_recv(cx) {
                    Poll::Ready(Some(d)) => d,
                    // Ends the connection, unless the peer already did.
                    Poll::Ready(None) => return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into())),
                    Poll::Pending => return Poll::Pending,
                }
            } else {
                match rx.try_recv() {
                    Ok(d) => d,
                    Err(_) => break,
                }
            };
            let n = next.len().min(bufs[count].len());
            bufs[count][..n].copy_from_slice(&next[..n]);
            meta[count] = RecvMeta {
                addr: self.peer,
                len: n,
                stride: n,
                ecn: None,
                dst_ip: None,
            };
            count += 1;
        }
        Poll::Ready(Ok(count))
    }

    fn local_addr(&self) -> io::Result<SocketAddr> {
        Ok(self.local)
    }

    fn may_fragment(&self) -> bool {
        false
    }
}

/// Placeholder addresses of the two ends of a pipe.
pub const PIPE_CLIENT: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), 1);
pub const PIPE_SERVER: SocketAddr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 3)), 1);

/// Whether a connection runs through SSH or TCP.
pub fn is_pipe(conn: &quinn::Connection) -> bool {
    [PIPE_CLIENT, PIPE_SERVER].contains(&conn.remote_address())
}

/// Why a connection ended, for the user.
pub fn describe(conn: &quinn::Connection, e: &quinn::ConnectionError) -> String {
    match e {
        // What quinn says when `poll_recv` failed.
        quinn::ConnectionError::TransportError(_) if is_pipe(conn) => {
            "the SSH session or TCP connection to the other side ended".into()
        }
        e => e.to_string(),
    }
}

type ReserveFuture = Pin<
    Box<dyn Future<Output = Result<mpsc::OwnedPermit<Vec<u8>>, mpsc::error::SendError<()>>> + Send>,
>;

struct PipePoller {
    tx: mpsc::Sender<Vec<u8>>,
    fut: Mutex<Option<ReserveFuture>>,
}

impl fmt::Debug for PipePoller {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PipePoller")
    }
}

impl UdpPoller for PipePoller {
    fn poll_writable(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let fut = this.fut.get_mut().expect("poller lock");
        let pending = fut.get_or_insert_with(|| Box::pin(this.tx.clone().reserve_owned()));
        match pending.as_mut().poll(cx) {
            Poll::Ready(result) => {
                *fut = None;
                // Dropping the permit releases the slot for the actual send. On
                // a closed pipe, `try_send` decides what to do.
                drop(result);
                Poll::Ready(Ok(()))
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc as smpsc;

    struct ChanWriter(smpsc::Sender<Vec<u8>>);
    impl Write for ChanWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0
                .send(buf.to_vec())
                .map_err(|_| io::ErrorKind::BrokenPipe)?;
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }
    struct ChanReader(smpsc::Receiver<Vec<u8>>, Vec<u8>, usize);
    impl Read for ChanReader {
        fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
            if self.2 >= self.1.len() {
                match self.0.recv() {
                    Ok(v) => {
                        self.1 = v;
                        self.2 = 0;
                    }
                    Err(_) => return Ok(0),
                }
            }
            let n = buf.len().min(self.1.len() - self.2);
            buf[..n].copy_from_slice(&self.1[self.2..self.2 + n]);
            self.2 += n;
            Ok(n)
        }
    }

    #[test]
    fn quic_over_pipe() {
        let rt = crate::session::runtime().unwrap();
        rt.block_on(async {
            let a: SocketAddr = "127.0.0.2:1".parse().unwrap();
            let b: SocketAddr = "127.0.0.3:1".parse().unwrap();
            let (atx, arx) = smpsc::channel();
            let (btx, brx) = smpsc::channel();
            let client =
                PipeSocket::new(ChanReader(brx, Vec::new(), 0), ChanWriter(atx), a, b).unwrap();
            let server =
                PipeSocket::new(ChanReader(arx, Vec::new(), 0), ChanWriter(btx), b, a).unwrap();
            let id = crate::transport::Identity::generate().unwrap();
            let fp = id.fingerprint();
            let scfg =
                crate::transport::server_config(&id, crate::Congestion::Cubic, true).unwrap();
            let sep = crate::transport::pipe_endpoint(server, Some(scfg)).unwrap();
            let cep = crate::transport::pipe_endpoint(client, None).unwrap();
            let accept = tokio::spawn(async move {
                let conn = sep.accept().await.unwrap().await.unwrap();
                let mut s = conn.accept_uni().await.unwrap();
                let data = s.read_to_end(10 << 20).await.unwrap();
                conn.close(0u32.into(), b"");
                data.len()
            });
            let (_ep, conn, _) = crate::transport::connect_on(
                cep,
                b,
                Some(fp),
                crate::Congestion::Cubic,
                true,
                std::time::Duration::from_secs(5),
            )
            .await
            .unwrap();
            let mut s = conn.open_uni().await.unwrap();
            s.write_all(&vec![7u8; 3 << 20]).await.unwrap();
            s.finish().unwrap();
            assert_eq!(accept.await.unwrap(), 3 << 20);
        });
    }
}
