use std::{
    collections::{BTreeMap, VecDeque},
    fs::{self, OpenOptions},
    io::Write,
    net::{IpAddr, SocketAddr},
    os::unix::fs::OpenOptionsExt,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{SystemTime, UNIX_EPOCH},
};

use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use http_body_util::BodyExt;
use hudsucker::{
    Body, HttpContext, HttpHandler, Proxy, RequestOrResponse,
    certificate_authority::RcgenAuthority,
    hyper::{Request, Response, StatusCode, body::Body as _, header},
    rcgen::{BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose},
    rustls::crypto::aws_lc_rs,
};
use rmcp::schemars;
use serde::{Deserialize, Serialize};
use tokio::{
    net::TcpListener,
    sync::{Mutex, RwLock},
    task::JoinHandle,
};
use tokio_util::sync::CancellationToken;

use crate::device::{AppScope, push_bounded};

#[derive(Clone)]
pub struct Network {
    records: Arc<RwLock<BTreeMap<AppScope, VecDeque<Record>>>>,
    next_id: Arc<AtomicU64>,
    active: Arc<Mutex<BTreeMap<AppScope, ActiveProxy>>>,
    directory: PathBuf,
    capture_bodies: bool,
    stop: CancellationToken,
}

struct ActiveProxy {
    setup: Setup,
    task: JoinHandle<()>,
    stop: CancellationToken,
}

#[derive(Clone, Serialize)]
pub struct Setup {
    #[serde(flatten)]
    scope: AppScope,
    address: SocketAddr,
    certificate_path: PathBuf,
    device_ip: IpAddr,
    username: &'static str,
    password: String,
}

#[derive(Clone)]
pub struct Binding {
    address: SocketAddr,
    device_ip: IpAddr,
    scope: AppScope,
}

impl std::str::FromStr for Binding {
    type Err = anyhow::Error;
    fn from_str(value: &str) -> Result<Self> {
        let fields: Vec<_> = value.split(',').collect();
        let [address, device_ip, udid, bundle_id] = fields.as_slice() else {
            anyhow::bail!("Expected MAC_IP:PORT,IPHONE_IP,UDID,BUNDLE_ID");
        };
        let address: SocketAddr = address.parse()?;
        let device_ip: IpAddr = device_ip.parse()?;
        ensure!(
            !address.ip().is_unspecified() && !device_ip.is_unspecified(),
            "Proxy requires a specific Mac address and iPhone address"
        );
        ensure!(
            !udid.is_empty()
                && bundle_id.contains('.')
                && bundle_id.split('.').all(|part| !part.is_empty()
                    && part
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')),
            "Invalid UDID or app bundle ID"
        );
        Ok(Self {
            address,
            device_ip,
            scope: AppScope {
                udid: (*udid).into(),
                bundle_id: (*bundle_id).into(),
            },
        })
    }
}

#[derive(Serialize, Clone)]
pub struct Record {
    id: u64,
    timestamp_ms: u128,
    #[serde(flatten)]
    scope: AppScope,
    client_ip: IpAddr,
    method: String,
    url: String,
    domain: String,
    status: Option<u16>,
    request_body: Option<String>,
    response_body: Option<String>,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Query {
    request_id: Option<u64>,
    #[serde(flatten)]
    scope: AppScope,
    domain_filter: Option<String>,
    method_filter: Option<String>,
    limit: Option<usize>,
    #[serde(default)]
    include_body: bool,
}

impl Network {
    pub async fn query(&self, query: Query) -> Vec<Record> {
        let records = self.records.read().await;
        let Some(records) = records.get(&query.scope) else {
            return Vec::new();
        };
        records
            .iter()
            .rev()
            .filter(|record| {
                query.request_id.is_none_or(|id| record.id == id)
                    && query.domain_filter.as_ref().is_none_or(|domain| {
                        record
                            .domain
                            .to_ascii_lowercase()
                            .contains(&domain.to_ascii_lowercase())
                    })
                    && query
                        .method_filter
                        .as_ref()
                        .is_none_or(|method| method.eq_ignore_ascii_case(&record.method))
            })
            .take(
                query
                    .limit
                    .unwrap_or(30)
                    .min(if query.include_body { 30 } else { 1000 }),
            )
            .map(|record| {
                if query.include_body {
                    return record.clone();
                }
                Record {
                    id: record.id,
                    timestamp_ms: record.timestamp_ms,
                    scope: record.scope.clone(),
                    client_ip: record.client_ip,
                    method: record.method.clone(),
                    url: record.url.clone(),
                    domain: record.domain.clone(),
                    status: record.status,
                    request_body: None,
                    response_body: None,
                }
            })
            .collect()
    }

    pub fn new(directory: PathBuf, capture_bodies: bool, stop: CancellationToken) -> Self {
        Self {
            records: Default::default(),
            next_id: Default::default(),
            active: Default::default(),
            directory,
            capture_bodies,
            stop,
        }
    }

    pub async fn setup_for(&self, scope: &AppScope) -> Option<Setup> {
        self.active
            .lock()
            .await
            .get(scope)
            .map(|proxy| proxy.setup.clone())
    }

    pub async fn start(&self, binding: Binding) -> Result<Setup> {
        let mut active = self.active.lock().await;
        ensure!(!self.stop.is_cancelled(), "Phiên đang dừng");
        if let Some(current) = active.get(&binding.scope)
            && !current.task.is_finished()
            && current.setup.device_ip == binding.device_ip
            && (binding.address.port() == 0 || current.setup.address == binding.address)
        {
            return Ok(current.setup.clone());
        }
        ensure!(
            active.contains_key(&binding.scope) || active.len() < 12,
            "At most 12 app proxy endpoints can run in a session"
        );
        let listener = TcpListener::bind(binding.address)
            .await
            .with_context(|| format!("Cannot bind app proxy {}", binding.address))?;
        let (issuer, certificate_path) = certificate(&self.directory)?;
        let setup = Setup {
            address: listener.local_addr()?,
            certificate_path,
            scope: binding.scope,
            device_ip: binding.device_ip,
            username: "ios-agent",
            password: uuid::Uuid::new_v4().simple().to_string(),
        };
        let credentials = STANDARD.encode(format!("{}:{}", setup.username, setup.password));
        let handler = Recorder {
            records: self.records.clone(),
            next_id: self.next_id.clone(),
            scope: setup.scope.clone(),
            device_ip: setup.device_ip,
            authorization: format!("Basic {credentials}"),
            capture_bodies: self.capture_bodies,
            request_id: None,
            tunnel_authorized: false,
        };
        let ca = RcgenAuthority::new(issuer, 128, aws_lc_rs::default_provider());
        let proxy_stop = self.stop.child_token();
        let proxy = Proxy::builder()
            .with_listener(listener)
            .with_ca(ca)
            .with_rustls_connector(aws_lc_rs::default_provider())
            .with_http_handler(handler)
            .with_graceful_shutdown(proxy_stop.clone().cancelled_owned())
            .build()?;
        let task = tokio::spawn(async move {
            if let Err(error) = proxy.start().await {
                tracing::error!(%error, "App proxy stopped");
            }
        });
        if let Some(previous) = active.insert(
            setup.scope.clone(),
            ActiveProxy {
                setup: setup.clone(),
                task,
                stop: proxy_stop,
            },
        ) {
            previous.stop.cancel();
        }
        Ok(setup)
    }

    pub async fn shutdown(&self) {
        self.stop.cancel();
        let mut active = std::mem::take(&mut *self.active.lock().await);
        if tokio::time::timeout(std::time::Duration::from_secs(2), async {
            for proxy in active.values_mut() {
                let _ = (&mut proxy.task).await;
            }
        })
        .await
        .is_err()
        {
            for proxy in active.into_values() {
                proxy.task.abort();
            }
        }
    }
}

fn certificate(directory: &Path) -> Result<(Issuer<'static, KeyPair>, PathBuf)> {
    fs::create_dir_all(directory)?;
    let public_path = directory.join("ca.pem");
    let private_path = directory.join("ca.key");
    if !private_path.exists() && !public_path.exists() {
        let key = KeyPair::generate()?;
        let mut params = CertificateParams::default();
        params
            .distinguished_name
            .push(DnType::CommonName, "iOS Agent MCP Local Development CA");
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
        let cert = params.self_signed(&key)?;
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&private_path)?
            .write_all(key.serialize_pem().as_bytes())?;
        fs::write(directory.join("ca.cer"), cert.der())?;
        fs::write(&public_path, cert.pem())?;
    }
    let key = KeyPair::from_pem(
        &fs::read_to_string(private_path).context("Missing matching proxy CA private key")?,
    )?;
    let issuer = Issuer::from_ca_cert_pem(&fs::read_to_string(public_path)?, key)?;
    Ok((issuer, directory.join("ca.cer")))
}

#[derive(Clone)]
struct Recorder {
    records: Arc<RwLock<BTreeMap<AppScope, VecDeque<Record>>>>,
    next_id: Arc<AtomicU64>,
    scope: AppScope,
    device_ip: IpAddr,
    authorization: String,
    tunnel_authorized: bool,
    capture_bodies: bool,
    request_id: Option<u64>,
}

impl HttpHandler for Recorder {
    async fn handle_request(
        &mut self,
        ctx: &HttpContext,
        mut request: Request<Body>,
    ) -> RequestOrResponse {
        self.request_id = None;
        let ip = ctx.client_addr.ip();
        if ip != self.device_ip {
            return forbidden().into();
        }
        let authorized = request
            .headers_mut()
            .remove(header::PROXY_AUTHORIZATION)
            .and_then(|value| value.to_str().ok().map(|text| text == self.authorization))
            .unwrap_or(false);
        if !authorized && !self.tunnel_authorized {
            return proxy_auth_required().into();
        }
        let host = request
            .uri()
            .host()
            .unwrap_or_default()
            .trim_matches(['[', ']']);
        if host.eq_ignore_ascii_case("localhost")
            || host
                .parse::<IpAddr>()
                .is_ok_and(|ip| ip.is_loopback() || ip.is_unspecified())
        {
            return forbidden().into();
        }
        if request.method() == hudsucker::hyper::Method::CONNECT {
            self.tunnel_authorized = true;
            return request.into();
        }
        let (parts, body) = request.into_parts();
        let (body, request_body) =
            sample(&parts.headers, body, self.capture_bodies, 16 * 1024).await;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed) + 1;
        self.request_id = Some(id);
        let record = Record {
            id,
            timestamp_ms: SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap_or_default()
                .as_millis(),
            scope: self.scope.clone(),
            client_ip: ip,
            method: parts.method.to_string(),
            domain: parts.uri.host().unwrap_or_default().to_owned(),
            url: parts.uri.to_string().chars().take(8192).collect(),
            status: None,
            request_body,
            response_body: None,
        };
        push_bounded(
            self.records
                .write()
                .await
                .entry(self.scope.clone())
                .or_default(),
            record,
            300,
        );
        Request::from_parts(parts, body).into()
    }

    async fn handle_response(
        &mut self,
        _ctx: &HttpContext,
        response: Response<Body>,
    ) -> Response<Body> {
        let Some(id) = self.request_id.take() else {
            return response;
        };
        let (parts, body) = response.into_parts();
        let (body, response_body) =
            sample(&parts.headers, body, self.capture_bodies, 32 * 1024).await;
        let mut records = self.records.write().await;
        if let Some(record) = records
            .get_mut(&self.scope)
            .and_then(|records| records.iter_mut().rev().find(|record| record.id == id))
        {
            record.status = Some(parts.status.as_u16());
            record.response_body = response_body;
        }
        Response::from_parts(parts, body)
    }
}

fn forbidden() -> Response<Body> {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::FORBIDDEN;
    response
}

fn proxy_auth_required() -> Response<Body> {
    let mut response = Response::new(Body::empty());
    *response.status_mut() = StatusCode::PROXY_AUTHENTICATION_REQUIRED;
    response.headers_mut().insert(
        header::PROXY_AUTHENTICATE,
        hudsucker::hyper::header::HeaderValue::from_static("Basic realm=\"iOS Agent App\""),
    );
    response
}

async fn sample(
    headers: &hudsucker::hyper::HeaderMap,
    body: Body,
    enabled: bool,
    limit: u64,
) -> (Body, Option<String>) {
    let textual = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            let value = value.to_ascii_lowercase();
            value.starts_with("text/") || value.contains("json")
        });
    if !enabled
        || !textual
        || headers.contains_key(header::CONTENT_ENCODING)
        || !body
            .size_hint()
            .upper()
            .is_some_and(|size| (1..=limit).contains(&size))
    {
        return (body, None);
    }
    match body.collect().await {
        Ok(collected) => {
            let bytes = collected.to_bytes();
            let preview = std::str::from_utf8(&bytes).ok().map(str::to_owned);
            (Body::from(bytes), preview)
        }
        Err(err) => {
            let stream = futures_util::stream::once(async move { Err(err) });
            (Body::from(http_body_util::StreamBody::new(stream)), None)
        }
    }
}
