use super::error::ReadError;
use super::sasl;
use crate::config::{ClusterConfig, SaslConfig, SaslMechanism};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, ApiVersionsResponse, RequestHeader, ResponseHeader,
    SaslAuthenticateRequest, SaslHandshakeRequest,
};
use kafka_protocol::protocol::{Decodable, Encodable, Request, StrBytes};
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::oneshot;

/// (api, lowest version we accept, highest we implement). The floors are
/// where read-committed reads become expressible: Fetch 4 carries aborted
/// transactions, ListOffsets 2 carries the isolation level.
pub const VERSIONS: &[(ApiKey, i16, i16)] = &[
    (ApiKey::Fetch, 4, 12),
    (ApiKey::ListOffsets, 2, 7),
    (ApiKey::Metadata, 1, 9),
    (ApiKey::ApiVersions, 0, 3),
    (ApiKey::SaslHandshake, 1, 1),
    (ApiKey::SaslAuthenticate, 0, 2),
];

const CLIENT_ID: &str = "arne";
const MAX_FRAME: usize = 64 * 1024 * 1024;
const HANDSHAKE_CALL: Duration = Duration::from_secs(10);

pub enum Security {
    Plaintext,
    Sasl {
        tls: bool,
        server_name: String,
        config: SaslConfig,
    },
}

impl Security {
    pub fn for_cluster(cfg: &ClusterConfig, host: &str) -> Security {
        match &cfg.sasl {
            None => Security::Plaintext,
            Some(s) => Security::Sasl {
                tls: s.tls,
                server_name: host.to_string(),
                config: s.clone(),
            },
        }
    }
}

type Waiters = HashMap<i32, oneshot::Sender<Result<Bytes, ReadError>>>;
type Pending = Arc<Mutex<Option<Waiters>>>;
type Reader = Box<dyn AsyncRead + Send + Unpin>;
type Writer = Box<dyn AsyncWrite + Send + Unpin>;

pub struct Connection {
    writer: tokio::sync::Mutex<Writer>,
    pending: Pending,
    next_correlation: AtomicI32,
    versions: HashMap<i16, (i16, i16)>,
    dead: Arc<AtomicBool>,
}

impl std::fmt::Debug for Connection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connection")
            .field("dead", &self.is_dead())
            .finish()
    }
}

impl Connection {
    pub async fn open(
        addr: &str,
        security: &Security,
        timeout: Duration,
    ) -> Result<Connection, ReadError> {
        tokio::time::timeout(timeout, Self::open_inner(addr, security))
            .await
            .map_err(|_| ReadError::Timeout(format!("connecting to {addr}")))?
    }

    async fn open_inner(addr: &str, security: &Security) -> Result<Connection, ReadError> {
        let tcp = TcpStream::connect(addr)
            .await
            .map_err(|e| ReadError::Transport(format!("connect {addr}: {e}")))?;
        tcp.set_nodelay(true).ok();
        socket2::SockRef::from(&tcp).set_keepalive(true).ok();
        let (reader, writer): (Reader, Writer) = match security {
            Security::Sasl {
                tls: true,
                server_name,
                ..
            } => {
                let connector = tokio_rustls::TlsConnector::from(tls_config());
                let name =
                    rustls::pki_types::ServerName::try_from(server_name.clone()).map_err(|e| {
                        ReadError::Transport(format!("TLS server name {server_name}: {e}"))
                    })?;
                let stream = connector
                    .connect(name, tcp)
                    .await
                    .map_err(|e| ReadError::Transport(format!("TLS handshake with {addr}: {e}")))?;
                let (r, w) = tokio::io::split(stream);
                (Box::new(r), Box::new(w))
            }
            _ => {
                let (r, w) = tokio::io::split(tcp);
                (Box::new(r), Box::new(w))
            }
        };
        let pending: Pending = Arc::new(Mutex::new(Some(HashMap::new())));
        let dead = Arc::new(AtomicBool::new(false));
        tokio::spawn(read_loop(reader, pending.clone(), dead.clone()));
        let mut conn = Connection {
            writer: tokio::sync::Mutex::new(writer),
            pending,
            next_correlation: AtomicI32::new(1),
            versions: HashMap::new(),
            dead,
        };
        conn.negotiate_versions().await?;
        if let Security::Sasl { config, .. } = security {
            conn.authenticate(config).await?;
        }
        Ok(conn)
    }

    async fn negotiate_versions(&mut self) -> Result<(), ReadError> {
        let req = ApiVersionsRequest::default()
            .with_client_software_name(StrBytes::from_string(CLIENT_ID.to_string()))
            .with_client_software_version(StrBytes::from_string(
                env!("CARGO_PKG_VERSION").to_string(),
            ));
        let res: ApiVersionsResponse = self.call_version(req, 3, HANDSHAKE_CALL).await?;
        if res.error_code != 0 {
            return Err(ReadError::Unsupported(format!(
                "ApiVersions error code {}",
                res.error_code
            )));
        }
        self.versions = res
            .api_keys
            .iter()
            .map(|v| (v.api_key, (v.min_version, v.max_version)))
            .collect();
        Ok(())
    }

    async fn authenticate(&self, config: &SaslConfig) -> Result<(), ReadError> {
        let mechanism = match config.mechanism {
            SaslMechanism::Plain => "PLAIN",
            SaslMechanism::ScramSha256 => sasl::Mechanism::Sha256.name(),
            SaslMechanism::ScramSha512 => sasl::Mechanism::Sha512.name(),
        };
        let handshake = SaslHandshakeRequest::default()
            .with_mechanism(StrBytes::from_string(mechanism.to_string()));
        let res = self.call(handshake, HANDSHAKE_CALL).await?;
        if res.error_code != 0 {
            return Err(ReadError::Auth(format!(
                "SASL mechanism {mechanism} refused (error {})",
                res.error_code
            )));
        }
        match config.mechanism {
            SaslMechanism::Plain => {
                self.sasl_round(sasl::plain(&config.username, &config.password))
                    .await?;
            }
            SaslMechanism::ScramSha256 | SaslMechanism::ScramSha512 => {
                let m = if matches!(config.mechanism, SaslMechanism::ScramSha256) {
                    sasl::Mechanism::Sha256
                } else {
                    sasl::Mechanism::Sha512
                };
                let mut scram = sasl::Scram::new(m, &config.username, &config.password);
                let server_first = self.sasl_round(scram.client_first()).await?;
                let server_final = self.sasl_round(scram.client_final(&server_first)?).await?;
                scram.verify_server_final(&server_final)?;
            }
        }
        Ok(())
    }

    async fn sasl_round(&self, auth_bytes: Vec<u8>) -> Result<Vec<u8>, ReadError> {
        let req = SaslAuthenticateRequest::default().with_auth_bytes(Bytes::from(auth_bytes));
        let res = self.call(req, HANDSHAKE_CALL).await?;
        if res.error_code != 0 {
            let detail = res
                .error_message
                .as_ref()
                .map(|m| m.to_string())
                .unwrap_or_default();
            return Err(ReadError::Auth(format!(
                "SASL authentication failed: {detail}"
            )));
        }
        Ok(res.auth_bytes.to_vec())
    }

    pub fn version_for<R: Request>(&self) -> Option<i16> {
        let key = ApiKey::try_from(R::KEY).ok()?;
        let (floor, cap) = VERSIONS
            .iter()
            .find(|(k, _, _)| *k == key)
            .map(|(_, floor, cap)| (*floor, *cap))?;
        let (min, max) = *self.versions.get(&R::KEY)?;
        let chosen = max.min(cap);
        (chosen >= min && chosen >= floor && chosen >= R::VERSIONS.min).then_some(chosen)
    }

    pub fn is_dead(&self) -> bool {
        self.dead.load(Ordering::SeqCst)
    }

    pub async fn call<R: Request>(
        &self,
        req: R,
        deadline: Duration,
    ) -> Result<R::Response, ReadError> {
        let version = self.version_for::<R>().ok_or_else(|| {
            ReadError::Unsupported(format!(
                "broker and client share no version of API {}",
                R::KEY
            ))
        })?;
        self.call_version(req, version, deadline).await
    }

    async fn call_version<R: Request>(
        &self,
        req: R,
        version: i16,
        deadline: Duration,
    ) -> Result<R::Response, ReadError> {
        if self.is_dead() {
            return Err(ReadError::Transport("connection is closed".into()));
        }
        let api_key = ApiKey::try_from(R::KEY)
            .map_err(|_| ReadError::Unsupported(format!("API {}", R::KEY)))?;
        let correlation_id = self.next_correlation.fetch_add(1, Ordering::SeqCst);
        let header = RequestHeader::default()
            .with_request_api_key(R::KEY)
            .with_request_api_version(version)
            .with_correlation_id(correlation_id)
            .with_client_id(Some(StrBytes::from_string(CLIENT_ID.to_string())));
        let mut body = BytesMut::new();
        header
            .encode(&mut body, api_key.request_header_version(version))
            .map_err(|e| ReadError::Decode(format!("encode header: {e}")))?;
        req.encode(&mut body, version)
            .map_err(|e| ReadError::Decode(format!("encode request: {e}")))?;
        let mut frame = BytesMut::with_capacity(body.len() + 4);
        frame.put_i32(body.len() as i32);
        frame.put_slice(&body);

        let (tx, rx) = oneshot::channel();
        match self.pending.lock().expect("pending lock").as_mut() {
            Some(waiters) => {
                waiters.insert(correlation_id, tx);
            }
            None => return Err(ReadError::Transport("connection is closed".into())),
        }
        {
            let mut w = self.writer.lock().await;
            if let Err(e) = w.write_all(&frame).await {
                self.forget(correlation_id);
                self.dead.store(true, Ordering::SeqCst);
                return Err(ReadError::Transport(format!("write: {e}")));
            }
        }
        let raw = match tokio::time::timeout(deadline, rx).await {
            Ok(Ok(result)) => result?,
            Ok(Err(_)) => {
                return Err(ReadError::Transport(
                    "connection closed while waiting".into(),
                ));
            }
            Err(_) => {
                self.forget(correlation_id);
                self.dead.store(true, Ordering::SeqCst);
                return Err(ReadError::Timeout(format!("API {} request", R::KEY)));
            }
        };
        let mut buf = raw;
        ResponseHeader::decode(&mut buf, api_key.response_header_version(version))
            .map_err(|e| ReadError::Decode(format!("response header: {e}")))?;
        R::Response::decode(&mut buf, version)
            .map_err(|e| ReadError::Decode(format!("response body: {e}")))
    }

    fn forget(&self, correlation_id: i32) {
        if let Some(waiters) = self.pending.lock().expect("pending lock").as_mut() {
            waiters.remove(&correlation_id);
        }
    }
}

async fn read_loop(mut reader: Reader, pending: Pending, dead: Arc<AtomicBool>) {
    let failure = loop {
        let mut len = [0u8; 4];
        if let Err(e) = reader.read_exact(&mut len).await {
            break format!("read: {e}");
        }
        let len = i32::from_be_bytes(len);
        if len < 4 || len as usize > MAX_FRAME {
            break format!("frame length {len} out of range");
        }
        let mut body = vec![0u8; len as usize];
        if let Err(e) = reader.read_exact(&mut body).await {
            break format!("read: {e}");
        }
        let correlation_id = (&body[0..4]).get_i32();
        let waiter = pending
            .lock()
            .expect("pending lock")
            .as_mut()
            .and_then(|w| w.remove(&correlation_id));
        if let Some(tx) = waiter {
            let _ = tx.send(Ok(Bytes::from(body)));
        }
    };
    dead.store(true, Ordering::SeqCst);
    if let Some(waiters) = pending.lock().expect("pending lock").take() {
        for (_, tx) in waiters {
            let _ = tx.send(Err(ReadError::Transport(failure.clone())));
        }
    }
}

fn tls_config() -> Arc<rustls::ClientConfig> {
    static CONFIG: std::sync::OnceLock<Arc<rustls::ClientConfig>> = std::sync::OnceLock::new();
    CONFIG
        .get_or_init(|| {
            let mut roots = rustls::RootCertStore::empty();
            roots.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
            Arc::new(
                rustls::ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            )
        })
        .clone()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::{BufMut, BytesMut};
    use kafka_protocol::messages::api_versions_response::ApiVersion;
    use kafka_protocol::messages::{
        ApiKey, ApiVersionsResponse, FetchRequest, ListOffsetsRequest, MetadataRequest,
        MetadataResponse, RequestHeader, ResponseHeader, SaslAuthenticateRequest,
        SaslAuthenticateResponse, SaslHandshakeResponse,
    };
    use kafka_protocol::protocol::{
        Decodable, Encodable, StrBytes, decode_request_header_from_buffer,
    };
    use std::sync::Arc;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::{TcpListener, TcpStream};

    async fn read_frame(stream: &mut TcpStream) -> Option<(RequestHeader, BytesMut)> {
        let mut len = [0u8; 4];
        stream.read_exact(&mut len).await.ok()?;
        let mut body = vec![0u8; i32::from_be_bytes(len) as usize];
        stream.read_exact(&mut body).await.ok()?;
        let mut buf = BytesMut::from(body.as_slice());
        let header = decode_request_header_from_buffer(&mut buf).ok()?;
        Some((header, buf))
    }

    async fn write_frame(stream: &mut TcpStream, api: ApiKey, header: &RequestHeader, body: &[u8]) {
        let mut buf = BytesMut::new();
        ResponseHeader::default()
            .with_correlation_id(header.correlation_id)
            .encode(
                &mut buf,
                api.response_header_version(header.request_api_version),
            )
            .unwrap();
        buf.put_slice(body);
        let mut frame = BytesMut::new();
        frame.put_i32(buf.len() as i32);
        frame.put_slice(&buf);
        stream.write_all(&frame).await.unwrap();
    }

    fn encoded<T: Encodable>(body: &T, version: i16) -> Vec<u8> {
        let mut buf = BytesMut::new();
        body.encode(&mut buf, version).unwrap();
        buf.to_vec()
    }

    fn api_versions_with(advertise: &dyn Fn(ApiKey) -> Option<(i16, i16)>) -> ApiVersionsResponse {
        let v = |key: ApiKey, min: i16, max: i16| {
            let (min, max) = advertise(key).unwrap_or((min, max));
            ApiVersion::default()
                .with_api_key(key as i16)
                .with_min_version(min)
                .with_max_version(max)
        };
        ApiVersionsResponse::default().with_api_keys(vec![
            v(ApiKey::ApiVersions, 0, 3),
            v(ApiKey::Fetch, 4, 16),
            v(ApiKey::ListOffsets, 1, 7),
            v(ApiKey::Metadata, 0, 12),
            v(ApiKey::SaslHandshake, 0, 1),
            v(ApiKey::SaslAuthenticate, 0, 2),
        ])
    }

    fn api_versions() -> ApiVersionsResponse {
        api_versions_with(&|_| None)
    }

    async fn fake_broker_advertising(
        advertise: impl Fn(ApiKey) -> Option<(i16, i16)> + Send + Sync + 'static,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let advertise = Arc::new(advertise);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let advertise = advertise.clone();
                tokio::spawn(async move {
                    while let Some((header, _)) = read_frame(&mut stream).await {
                        let body =
                            encoded(&api_versions_with(&*advertise), header.request_api_version);
                        write_frame(&mut stream, ApiKey::ApiVersions, &header, &body).await;
                    }
                });
            }
        });
        addr
    }

    fn s(text: &str) -> StrBytes {
        StrBytes::from_string(text.to_string())
    }

    type Script = dyn Fn(RequestHeader, BytesMut) -> Option<Vec<u8>> + Send + Sync;

    /// Answers ApiVersions itself, then runs `script` per frame; `None` closes the socket.
    async fn fake_broker(
        script: impl Fn(RequestHeader, BytesMut) -> Option<Vec<u8>> + Send + Sync + 'static,
    ) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let script: Arc<Script> = Arc::new(script);
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let script = script.clone();
                tokio::spawn(async move {
                    while let Some((header, body)) = read_frame(&mut stream).await {
                        let api = ApiKey::try_from(header.request_api_key).unwrap();
                        let answer = match api {
                            ApiKey::ApiVersions => {
                                Some(encoded(&api_versions(), header.request_api_version))
                            }
                            _ => script(header.clone(), body),
                        };
                        match answer {
                            Some(bytes) => write_frame(&mut stream, api, &header, &bytes).await,
                            None => return,
                        }
                    }
                });
            }
        });
        addr
    }

    fn metadata_answer(header: &RequestHeader, cluster: &str) -> Vec<u8> {
        encoded(
            &MetadataResponse::default().with_cluster_id(Some(s(cluster))),
            header.request_api_version,
        )
    }

    fn sasl_plain_config(password: &str) -> Security {
        Security::Sasl {
            tls: false,
            server_name: "127.0.0.1".into(),
            config: crate::config::SaslConfig {
                mechanism: crate::config::SaslMechanism::Plain,
                username: "u".into(),
                password: password.into(),
                tls: false,
            },
        }
    }

    #[tokio::test]
    async fn negotiates_the_highest_shared_version_capped_by_what_we_implement() {
        let addr = fake_broker(|_, _| None).await;
        let conn = Connection::open(&addr, &Security::Plaintext, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(conn.version_for::<FetchRequest>(), Some(12));
        assert_eq!(conn.version_for::<ListOffsetsRequest>(), Some(7));
        assert_eq!(conn.version_for::<MetadataRequest>(), Some(9));
    }

    #[tokio::test]
    async fn a_broker_too_old_for_read_committed_fetches_gets_no_version() {
        let addr = fake_broker_advertising(|key| match key {
            ApiKey::Fetch => Some((0, 3)),
            ApiKey::ListOffsets => Some((0, 1)),
            _ => None,
        })
        .await;
        let conn = Connection::open(&addr, &Security::Plaintext, Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(conn.version_for::<FetchRequest>(), None);
        assert_eq!(conn.version_for::<ListOffsetsRequest>(), None);
        assert_eq!(conn.version_for::<MetadataRequest>(), Some(9));
    }

    #[tokio::test]
    async fn a_request_that_times_out_poisons_the_connection() {
        let addr = fake_broker(|_, _| {
            std::thread::sleep(Duration::from_millis(500));
            None
        })
        .await;
        let conn = Connection::open(&addr, &Security::Plaintext, Duration::from_secs(2))
            .await
            .unwrap();
        let err = conn
            .call(MetadataRequest::default(), Duration::from_millis(50))
            .await
            .unwrap_err();
        assert!(matches!(err, ReadError::Timeout(_)), "{err:?}");
        assert!(
            conn.is_dead(),
            "a connection that stopped answering is not reused"
        );
    }

    #[tokio::test]
    async fn two_requests_in_flight_each_get_their_own_response() {
        let addr = fake_broker(|header, _| {
            Some(metadata_answer(
                &header,
                &format!("answer-{}", header.correlation_id),
            ))
        })
        .await;
        let conn = Arc::new(
            Connection::open(&addr, &Security::Plaintext, Duration::from_secs(2))
                .await
                .unwrap(),
        );
        let (a, b) = tokio::join!(
            conn.call(MetadataRequest::default(), Duration::from_secs(2)),
            conn.call(MetadataRequest::default(), Duration::from_secs(2)),
        );
        let a = a.unwrap().cluster_id.unwrap().to_string();
        let b = b.unwrap().cluster_id.unwrap().to_string();
        assert_ne!(a, b);
        assert!(a.starts_with("answer-") && b.starts_with("answer-"));
    }

    #[tokio::test]
    async fn a_dropped_socket_fails_every_in_flight_request_and_marks_the_connection_dead() {
        let addr = fake_broker(|_, _| None).await;
        let conn = Connection::open(&addr, &Security::Plaintext, Duration::from_secs(2))
            .await
            .unwrap();
        let err = conn
            .call(MetadataRequest::default(), Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(matches!(err, ReadError::Transport(_)), "{err:?}");
        assert!(conn.is_dead());
    }

    #[tokio::test]
    async fn a_late_reply_after_a_timeout_is_discarded_and_a_fresh_connection_works() {
        let addr = fake_broker(|header, _| {
            if header.correlation_id == 2 {
                std::thread::sleep(Duration::from_millis(300));
            }
            Some(metadata_answer(&header, "c"))
        })
        .await;
        let conn = Connection::open(&addr, &Security::Plaintext, Duration::from_secs(2))
            .await
            .unwrap();
        let slow = conn
            .call(MetadataRequest::default(), Duration::from_millis(50))
            .await;
        assert!(matches!(slow, Err(ReadError::Timeout(_))), "{slow:?}");
        assert!(conn.is_dead());
        tokio::time::sleep(Duration::from_millis(400)).await;
        let again = Connection::open(&addr, &Security::Plaintext, Duration::from_secs(2))
            .await
            .unwrap();
        let fresh = again
            .call(MetadataRequest::default(), Duration::from_secs(2))
            .await;
        assert!(fresh.is_ok(), "{fresh:?}");
    }

    #[tokio::test]
    async fn sasl_plain_sends_handshake_then_credentials() {
        let seen = Arc::new(std::sync::Mutex::new(Vec::<Vec<u8>>::new()));
        let seen_in = seen.clone();
        let addr = fake_broker(move |header, mut body| {
            match ApiKey::try_from(header.request_api_key).unwrap() {
                ApiKey::SaslHandshake => Some(encoded(
                    &SaslHandshakeResponse::default().with_mechanisms(vec![s("PLAIN")]),
                    header.request_api_version,
                )),
                ApiKey::SaslAuthenticate => {
                    let req =
                        SaslAuthenticateRequest::decode(&mut body, header.request_api_version)
                            .unwrap();
                    seen_in.lock().unwrap().push(req.auth_bytes.to_vec());
                    Some(encoded(
                        &SaslAuthenticateResponse::default(),
                        header.request_api_version,
                    ))
                }
                _ => Some(metadata_answer(&header, "c")),
            }
        })
        .await;
        let conn = Connection::open(&addr, &sasl_plain_config("p"), Duration::from_secs(2))
            .await
            .unwrap();
        assert_eq!(seen.lock().unwrap().as_slice(), &[b"\0u\0p".to_vec()]);
        assert!(
            conn.call(MetadataRequest::default(), Duration::from_secs(2))
                .await
                .is_ok()
        );
    }

    #[tokio::test]
    async fn sasl_failure_is_named_as_auth() {
        let addr =
            fake_broker(
                |header, _| match ApiKey::try_from(header.request_api_key).unwrap() {
                    ApiKey::SaslHandshake => Some(encoded(
                        &SaslHandshakeResponse::default().with_mechanisms(vec![s("PLAIN")]),
                        header.request_api_version,
                    )),
                    ApiKey::SaslAuthenticate => Some(encoded(
                        &SaslAuthenticateResponse::default()
                            .with_error_code(58)
                            .with_error_message(Some(s("bad credentials"))),
                        header.request_api_version,
                    )),
                    _ => None,
                },
            )
            .await;
        let err = Connection::open(&addr, &sasl_plain_config("wrong"), Duration::from_secs(2))
            .await
            .unwrap_err();
        assert!(
            matches!(err, ReadError::Auth(ref m) if m.contains("bad credentials")),
            "{err:?}"
        );
    }
}
