use std::{
    io::{self, Write},
    net::{Shutdown, TcpStream},
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    thread,
};

pub(crate) const SPAWN_ERR_REPLY: &[u8] = b"-ERR unable to spawn client thread\r\n";

pub(crate) struct LiveGuard(pub(crate) Arc<AtomicUsize>);

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Release);
    }
}

pub(crate) struct PendingClient {
    guard: Option<LiveGuard>,
    socket: Option<TcpStream>,
    err_reply: Option<&'static [u8]>,
}

impl PendingClient {
    pub(crate) fn new(
        socket: TcpStream,
        guard: LiveGuard,
        err_reply: Option<&'static [u8]>,
    ) -> Self {
        Self {
            guard: Some(guard),
            socket: Some(socket),
            err_reply,
        }
    }

    pub(crate) fn activate(mut self) -> Option<(TcpStream, LiveGuard)> {
        Some((self.socket.take()?, self.guard.take()?))
    }
}

impl Drop for PendingClient {
    fn drop(&mut self) {
        if let Some(mut socket) = self.socket.take() {
            drop(self.guard.take());
            if let Some(reply) = self.err_reply
                && socket.set_nonblocking(true).is_ok()
            {
                let _ = socket.write_all(reply);
                let _ = socket.shutdown(Shutdown::Write);
            }
        }
    }
}

pub(crate) trait Spawner {
    fn spawn<F: FnOnce() + Send + 'static>(&mut self, name: String, task: F) -> io::Result<()>;
}

pub(crate) struct ThreadSpawner;

impl Spawner for ThreadSpawner {
    fn spawn<F: FnOnce() + Send + 'static>(&mut self, name: String, task: F) -> io::Result<()> {
        thread::Builder::new().name(name).spawn(task).map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Client;
    use rr_kernel::{Args, Reply};
    use rr_resp::Protocol;
    use rustls::{
        ClientConfig, ClientConnection, RootCertStore, StreamOwned, pki_types::CertificateDer,
    };
    use std::{fs, io::Read, net::TcpListener, path::Path, sync::Mutex, time::Duration};

    const CERT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/test-only-cert.pem");
    const KEY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/test-only-key.pem");
    const PING_QUIT: &[u8] = b"*1\r\n$4\r\nPING\r\n*1\r\n$4\r\nQUIT\r\n";

    struct FailFirstSpawner {
        failed: bool,
        handles: Arc<Mutex<Vec<thread::JoinHandle<()>>>>,
    }

    impl FailFirstSpawner {
        fn new() -> (Self, Arc<Mutex<Vec<thread::JoinHandle<()>>>>) {
            let handles = Arc::new(Mutex::new(Vec::new()));
            (
                Self {
                    failed: false,
                    handles: handles.clone(),
                },
                handles,
            )
        }
    }

    impl Spawner for FailFirstSpawner {
        fn spawn<F: FnOnce() + Send + 'static>(&mut self, name: String, task: F) -> io::Result<()> {
            if !self.failed {
                self.failed = true;
                return Err(io::Error::new(
                    io::ErrorKind::WouldBlock,
                    "simulated EAGAIN",
                ));
            }
            let handle = thread::Builder::new().name(name).spawn(task)?;
            self.handles
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push(handle);
            Ok(())
        }
    }

    struct Echo;

    impl Client for Echo {
        fn request(&mut self, args: Args, _: &mut Protocol) -> (Reply, bool) {
            let end = args.first().is_some_and(|a| a == b"QUIT");
            (
                Reply::Array(args.into_iter().map(Reply::Bulk).collect()),
                end,
            )
        }
    }

    #[test]
    fn plain_accept_loop_recovers_from_spawn_failure() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let max_clients = Arc::new(AtomicUsize::new(1));
        let live = Arc::new(AtomicUsize::new(0));
        let server_live = live.clone();
        let (mut spawner, handles) = FailFirstSpawner::new();

        let server = thread::spawn(move || {
            crate::accept_loop(
                listener.incoming().take(2),
                max_clients,
                server_live,
                |_| Echo,
                &mut spawner,
            )
        });

        let mut client1 = TcpStream::connect(addr).unwrap();
        client1
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut err_buf = Vec::new();
        client1.read_to_end(&mut err_buf).unwrap();
        assert_eq!(err_buf, SPAWN_ERR_REPLY);
        assert_eq!(live.load(Ordering::Acquire), 0);

        let mut client2 = TcpStream::connect(addr).unwrap();
        client2
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        client2.write_all(PING_QUIT).unwrap();
        let mut got = vec![0; PING_QUIT.len()];
        client2.read_exact(&mut got).unwrap();
        assert_eq!(got, PING_QUIT);

        assert!(server.join().unwrap().is_ok());
        let joined: Vec<_> = handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        assert_eq!(joined.len(), 1);
        for handle in joined {
            handle.join().unwrap();
        }
        assert_eq!(live.load(Ordering::Acquire), 0);
    }

    #[test]
    fn tls_accept_loop_recovers_from_spawn_failure() {
        let server_cfg =
            crate::tls::server_config(Path::new(CERT), Path::new(KEY), None, false).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let max_clients = Arc::new(AtomicUsize::new(1));
        let live = Arc::new(AtomicUsize::new(0));
        let server_live = live.clone();
        let (mut spawner, handles) = FailFirstSpawner::new();

        let server = thread::spawn(move || {
            crate::tls::accept_tls_loop(
                listener.incoming().take(2),
                server_cfg,
                max_clients,
                server_live,
                |_| Echo,
                &mut spawner,
            )
        });

        let mut client1 = TcpStream::connect(addr).unwrap();
        client1
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut buf = Vec::new();
        client1.read_to_end(&mut buf).unwrap();
        assert!(buf.is_empty());
        assert_eq!(live.load(Ordering::Acquire), 0);

        let mut roots = RootCertStore::empty();
        for cert in crate::tls::pem_blocks(&fs::read(CERT).unwrap(), &["CERTIFICATE"]).unwrap() {
            roots.add(CertificateDer::from(cert)).unwrap();
        }
        let client_cfg = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let conn =
            ClientConnection::new(Arc::new(client_cfg), "localhost".try_into().unwrap()).unwrap();
        let socket = TcpStream::connect(addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        let mut client2 = StreamOwned::new(conn, socket);
        client2.write_all(PING_QUIT).unwrap();
        let mut got = vec![0; PING_QUIT.len()];
        client2.read_exact(&mut got).unwrap();
        assert_eq!(got, PING_QUIT);

        assert!(server.join().unwrap().is_ok());
        let joined: Vec<_> = handles
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .drain(..)
            .collect();
        assert_eq!(joined.len(), 1);
        for handle in joined {
            handle.join().unwrap();
        }
        assert_eq!(live.load(Ordering::Acquire), 0);
    }
}
