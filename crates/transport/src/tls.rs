use super::{
    Client,
    accept::{LiveGuard, PendingClient, Spawner, ThreadSpawner},
};
use rr_kernel::{Reply, SocketIo, socket_io};
use rr_resp::Protocol;
use rustls::{
    ServerConfig, ServerConnection, StreamOwned,
    pki_types::{
        CertificateDer, PrivateKeyDer, PrivatePkcs1KeyDer, PrivatePkcs8KeyDer, PrivateSec1KeyDer,
    },
    server::WebPkiClientVerifier,
};
use std::{
    fs,
    io::{self, BufRead, Read, Write},
    net::{Shutdown, TcpListener, TcpStream},
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};
fn invalid(msg: &str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}
fn b64_decode(input: &[u8]) -> io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = 0u32;
    let mut bits = 0u32;
    let mut padded = false;
    for &c in input {
        if c.is_ascii_whitespace() {
            continue;
        }
        if c == b'=' {
            padded = true;
            continue;
        }
        if padded {
            return Err(invalid("invalid base64 padding in PEM"));
        }
        let v = match c {
            b'A'..=b'Z' => c - b'A',
            b'a'..=b'z' => c - b'a' + 26,
            b'0'..=b'9' => c - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => return Err(invalid("invalid base64 in PEM")),
        };
        buf = (buf << 6) | v as u32;
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
            buf &= (1 << bits) - 1;
        }
    }
    Ok(out)
}
pub(crate) fn pem_blocks(data: &[u8], wanted: &[&str]) -> io::Result<Vec<Vec<u8>>> {
    let text = String::from_utf8_lossy(data);
    let mut out = Vec::new();
    let mut current: Option<String> = None;
    let mut body = String::new();
    for line in text.lines() {
        let t = line.trim();
        if let Some(label) = t
            .strip_prefix("-----BEGIN ")
            .and_then(|x| x.strip_suffix("-----"))
        {
            current = Some(label.to_string());
            body.clear();
        } else if let Some(label) = t
            .strip_prefix("-----END ")
            .and_then(|x| x.strip_suffix("-----"))
        {
            if let Some(cur) = current.take()
                && cur == label
                && wanted.contains(&cur.as_str())
            {
                out.push(b64_decode(body.as_bytes())?);
            }
            body.clear();
        } else if current.is_some() {
            body.push_str(t);
        }
    }
    if current.is_some() {
        return Err(invalid("unterminated PEM block"));
    }
    Ok(out)
}
pub fn server_config(
    cert_path: &Path,
    key_path: &Path,
    ca_path: Option<&Path>,
    require_client: bool,
) -> io::Result<Arc<ServerConfig>> {
    if require_client && ca_path.is_none() {
        return Err(invalid("tls-auth-clients requires tls-ca-cert-file"));
    }
    let _ = rustls::crypto::ring::default_provider().install_default();
    let cert_data = fs::read(cert_path)?;
    let certs: Vec<CertificateDer<'static>> = pem_blocks(&cert_data, &["CERTIFICATE"])?
        .into_iter()
        .map(CertificateDer::from)
        .collect();
    if certs.is_empty() {
        return Err(invalid("no certificate in PEM file"));
    }
    let key_data = fs::read(key_path)?;
    let key_bytes = pem_blocks(
        &key_data,
        &["PRIVATE KEY", "RSA PRIVATE KEY", "EC PRIVATE KEY"],
    )?
    .into_iter()
    .next()
    .ok_or_else(|| invalid("no private key in PEM file"))?;
    let text = String::from_utf8_lossy(&key_data);
    let key = if text.contains("BEGIN RSA PRIVATE KEY") {
        PrivateKeyDer::Pkcs1(PrivatePkcs1KeyDer::from(key_bytes))
    } else if text.contains("BEGIN EC PRIVATE KEY") {
        PrivateKeyDer::Sec1(PrivateSec1KeyDer::from(key_bytes))
    } else {
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key_bytes))
    };
    let builder = ServerConfig::builder();
    let config = if let Some(ca) = ca_path {
        let ca_data = fs::read(ca)?;
        let mut roots = rustls::RootCertStore::empty();
        let blocks = pem_blocks(&ca_data, &["CERTIFICATE"])?;
        if blocks.is_empty() {
            return Err(invalid("no CA certificate in PEM file"));
        }
        for c in blocks {
            roots
                .add(CertificateDer::from(c))
                .map_err(|_| invalid("invalid CA certificate"))?;
        }
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots));
        let verifier = if require_client {
            verifier
                .build()
                .map_err(|_| invalid("invalid client verifier"))?
        } else {
            verifier
                .allow_unauthenticated()
                .build()
                .map_err(|_| invalid("invalid client verifier"))?
        };
        builder
            .with_client_cert_verifier(verifier)
            .with_single_cert(certs, key)
            .map_err(|_| invalid("invalid certificate or key"))?
    } else {
        builder
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(|_| invalid("invalid certificate or key"))?
    };
    Ok(Arc::new(config))
}
/// TLS stream that gathers encoded replies into one write.
///
/// Every write to a rustls stream becomes its own encrypted record and `send`,
/// and a reply is encoded in many small pieces. Replies are therefore held here
/// and sent before the next read that could wait for the peer.
struct TlsIo {
    tls: StreamOwned<ServerConnection, SocketIo>,
    out: Vec<u8>,
}
impl TlsIo {
    fn send(&mut self) -> io::Result<()> {
        if self.out.is_empty() {
            return Ok(());
        }
        let result = self
            .tls
            .write_all(&self.out)
            .and_then(|()| self.tls.flush());
        self.out.clear();
        self.out.shrink_to(super::MAX_RETAINED_BUF);
        result
    }
}
impl BufRead for TlsIo {
    fn fill_buf(&mut self) -> io::Result<&[u8]> {
        if !self.out.is_empty() {
            let buffered = matches!(self.tls.conn.reader().fill_buf(), Ok(b) if !b.is_empty());
            if !buffered {
                self.send()?;
            }
        }
        self.tls.fill_buf()
    }
    fn consume(&mut self, n: usize) {
        self.tls.consume(n);
    }
}
impl Read for TlsIo {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.fill_buf()?.read(buf)?;
        self.consume(n);
        Ok(n)
    }
}
fn serve_tls(
    socket: TcpStream,
    mut client: impl Client,
    config: Arc<ServerConfig>,
) -> io::Result<()> {
    socket.set_nodelay(true)?;
    socket.set_read_timeout(Some(Duration::from_secs(300)))?;
    socket.set_write_timeout(Some(Duration::from_secs(30)))?;
    let conn = ServerConnection::new(config).map_err(|_| invalid("TLS handshake setup failed"))?;
    let mut tls = TlsIo {
        tls: StreamOwned::new(conn, socket_io(&socket)?),
        out: Vec::with_capacity(512),
    };
    let mut p = Protocol::Resp2;
    loop {
        let frame = match rr_resp::read(&mut tls) {
            Ok(Some(a)) => a,
            Ok(None) => break,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                let _ = rr_resp::write(&mut tls.out, p, &Reply::err("ERR Protocol error"));
                let _ = tls.send();
                break;
            }
            Err(_) => break,
        };
        if frame.is_empty() {
            continue;
        }
        let (reply, end) = client.request(frame, &mut p);
        rr_resp::write(&mut tls.out, p, &reply)?;
        if end {
            tls.send()?;
            break;
        }
        if tls.out.len() >= super::MID_CHUNK_FLUSH_BYTES {
            tls.send()?;
        }
    }
    let _ = socket.shutdown(Shutdown::Both);
    let _ = client;
    Ok(())
}
pub(crate) fn accept_tls_loop<C: Client + Send + 'static>(
    incoming: impl Iterator<Item = io::Result<TcpStream>>,
    config: Arc<ServerConfig>,
    max_clients: Arc<AtomicUsize>,
    live: Arc<AtomicUsize>,
    factory: impl Fn(u64) -> C,
    spawner: &mut impl Spawner,
) -> io::Result<()> {
    for (id, entry) in incoming.enumerate() {
        let socket = entry?;
        if live.load(Ordering::Acquire) >= max_clients.load(Ordering::Acquire) {
            continue;
        }
        live.fetch_add(1, Ordering::Release);
        let guard = LiveGuard(live.clone());
        let c = factory(id as u64 + 1);
        let cfg = config.clone();
        let pending = PendingClient::new(socket, guard, None);
        if spawner
            .spawn(format!("tls-client-{id}"), move || {
                if let Some((socket, _guard)) = pending.activate() {
                    let _ = serve_tls(socket, c, cfg);
                }
            })
            .is_err()
        {
            continue;
        }
    }
    Ok(())
}
pub fn listen_tls<C: Client + Send + 'static>(
    listener: TcpListener,
    config: Arc<ServerConfig>,
    factory: impl Fn(u64) -> C,
) -> io::Result<()> {
    listen_tls_with_limit(
        listener,
        config,
        Arc::new(AtomicUsize::new(super::DEFAULT_MAX_CLIENTS)),
        factory,
    )
}
pub fn listen_tls_with_limit<C: Client + Send + 'static>(
    listener: TcpListener,
    config: Arc<ServerConfig>,
    max_clients: Arc<AtomicUsize>,
    factory: impl Fn(u64) -> C,
) -> io::Result<()> {
    let live = Arc::new(AtomicUsize::new(0));
    accept_tls_loop(
        listener.incoming(),
        config,
        max_clients,
        live,
        factory,
        &mut ThreadSpawner,
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use rr_kernel::Args;
    use rustls::{ClientConfig, ClientConnection, RootCertStore};
    use std::thread;

    /// Self-signed fixture for `localhost`, used only by this test.
    const CERT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/test-only-cert.pem");
    const KEY: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/test-only-key.pem");

    struct Echo;
    impl Client for Echo {
        fn request(&mut self, args: Args, _: &mut Protocol) -> (Reply, bool) {
            let end = args[0] == b"QUIT";
            (
                Reply::Array(args.into_iter().map(Reply::Bulk).collect()),
                end,
            )
        }
    }

    #[test]
    fn gathered_replies_stay_ordered_and_never_wait_for_a_partial_frame() {
        let config = server_config(Path::new(CERT), Path::new(KEY), None, false).unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = thread::spawn(move || {
            let (socket, _) = listener.accept().unwrap();
            serve_tls(socket, Echo, config)
        });

        let mut roots = RootCertStore::empty();
        for cert in pem_blocks(&fs::read(CERT).unwrap(), &["CERTIFICATE"]).unwrap() {
            roots.add(CertificateDer::from(cert)).unwrap();
        }
        let config = ClientConfig::builder()
            .with_root_certificates(roots)
            .with_no_client_auth();
        let conn =
            ClientConnection::new(Arc::new(config), "localhost".try_into().unwrap()).unwrap();
        let socket = TcpStream::connect(addr).unwrap();
        socket
            .set_read_timeout(Some(Duration::from_secs(10)))
            .unwrap();
        let mut client = StreamOwned::new(conn, socket);
        let expect = |client: &mut StreamOwned<_, _>, want: &[u8]| {
            let mut got = vec![0; want.len()];
            client.read_exact(&mut got).unwrap();
            assert_eq!(got, want);
        };

        // Two complete frames and the start of a third: both replies must
        // arrive although the server is still waiting for the rest.
        client
            .write_all(b"*1\r\n$1\r\na\r\n*1\r\n$1\r\nb\r\n*1\r\n$4\r\nQU")
            .unwrap();
        expect(&mut client, b"*1\r\n$1\r\na\r\n*1\r\n$1\r\nb\r\n");
        client.write_all(b"IT\r\n").unwrap();
        expect(&mut client, b"*1\r\n$4\r\nQUIT\r\n");
        server.join().unwrap().unwrap();
    }
}
