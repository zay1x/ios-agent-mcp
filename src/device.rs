use std::{
    collections::{BTreeMap, VecDeque},
    sync::Arc,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail, ensure};
use idevice::{
    IdeviceService,
    services::{
        installation_proxy::InstallationProxyClient,
        lockdown::LockdownClient,
        os_trace_relay::{OsTraceRelayClient, OsTraceRelayReceiver},
    },
    usbmuxd::{Connection, UsbmuxdAddr, UsbmuxdConnection, UsbmuxdDevice},
};
use rmcp::schemars;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{Mutex, RwLock},
    task::JoinSet,
    time::{interval, sleep, timeout},
};
use tokio_util::sync::CancellationToken;

const LABEL: &str = "ios-agent-mcp";
const LOG_LEASE: Duration = Duration::from_secs(30);

#[derive(
    Clone, Debug, Deserialize, Serialize, Eq, PartialEq, Ord, PartialOrd, schemars::JsonSchema,
)]
pub struct AppScope {
    pub udid: String,
    pub bundle_id: String,
}

#[derive(Clone, Serialize)]
struct InstalledApp {
    bundle_id: String,
    name: String,
    #[serde(skip)]
    executable: Option<String>,
}

struct AppLogs {
    last_read: Instant,
    lines: VecDeque<String>,
}

#[derive(Clone, Default)]
pub struct Devices {
    active: Arc<RwLock<BTreeMap<String, Arc<Device>>>>,
    pub error: Arc<RwLock<Option<String>>>,
}

#[derive(Clone, Serialize)]
pub struct Info {
    udid: String,
    name: Option<String>,
    ios_version: Option<String>,
    connection_type: &'static str,
    wda_status: &'static str,
    local_wda_port: u16,
    log_status: String,
    apps: Vec<InstalledApp>,
    apps_status: String,
}

struct Device {
    transport: UsbmuxdDevice,
    info: RwLock<Info>,
    logs: Mutex<BTreeMap<String, AppLogs>>,
    log_interest: tokio::sync::Notify,
    session: Mutex<Option<String>>,
    stop: CancellationToken,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct ScreenInput {
    #[serde(flatten)]
    scope: AppScope,
    #[serde(default = "enabled")]
    pub include_ui_tree: bool,
}

fn enabled() -> bool {
    true
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct LogQuery {
    #[serde(flatten)]
    scope: AppScope,
    keyword_filter: Option<String>,
    limit: Option<usize>,
}

#[derive(Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
enum Action {
    Tap,
    Swipe,
    Type,
    Home,
    LaunchApp,
    TerminateApp,
}

#[derive(Deserialize, schemars::JsonSchema)]
pub struct Interaction {
    #[serde(flatten)]
    scope: AppScope,
    action: Action,
    x: Option<f64>,
    y: Option<f64>,
    to_x: Option<f64>,
    to_y: Option<f64>,
    duration: Option<f64>,
    text: Option<String>,
}

pub fn push_bounded<T>(buffer: &mut VecDeque<T>, item: T, capacity: usize) {
    if buffer.len() == capacity {
        buffer.pop_front();
    }
    buffer.push_back(item);
}

impl Devices {
    pub async fn listen(self, client: reqwest::Client, stop: CancellationToken) {
        let mut ticks = interval(Duration::from_secs(2));
        let mut workers = JoinSet::new();
        loop {
            tokio::select! {
                _ = stop.cancelled() => break,
                _ = workers.join_next(), if !workers.is_empty() => {},
                _ = ticks.tick() => {
                    let found = tokio::select! {
                        _ = stop.cancelled() => break,
                        result = timeout(Duration::from_secs(2), Self::discover()) => result,
                    };
                    let found = match found {
                        Ok(Ok(found)) => found,
                        Ok(Err(err)) => { *self.error.write().await = Some(err.to_string()); continue; }
                        Err(err) => { *self.error.write().await = Some(err.to_string()); continue; }
                    };
                    *self.error.write().await = None;
                    let mut active = self.active.write().await;
                    active.retain(|udid, device| {
                        let current = found.get(udid).is_some_and(|updated|
                            updated.device_id == device.transport.device_id &&
                            updated.connection_type == device.transport.connection_type);
                        if !current { device.stop.cancel(); }
                        current
                    });
                    for (udid, transport) in found {
                        if active.contains_key(&udid) { continue; }
                        let listener = match TcpListener::bind("127.0.0.1:0").await {
                            Ok(listener) => listener,
                            Err(err) => { tracing::warn!(%err, "WDA port bind failed"); continue; }
                        };
                        let Ok(address) = listener.local_addr() else { continue };
                        let connection_type = match transport.connection_type {
                            Connection::Usb => "USB", Connection::Network(_) => "WiFi", _ => "Unknown",
                        };
                        let device = Arc::new(Device {
                            info: RwLock::new(Info { udid: udid.clone(), name: None, ios_version: None,
                                connection_type, wda_status: "NotRunning", local_wda_port: address.port(),
                                log_status: "Idle".into(), apps: Vec::new(), apps_status: "Loading".into() }),
                            transport, logs: Mutex::default(), log_interest: Default::default(), session: Mutex::default(),
                            stop: stop.child_token(),
                        });
                        active.insert(udid, device.clone());
                        let client = client.clone();
                        workers.spawn(async move { device.run(listener, client).await; });
                    }
                }
            }
        }
        workers.shutdown().await;
    }

    async fn discover() -> Result<BTreeMap<String, UsbmuxdDevice>> {
        let mut mux = UsbmuxdConnection::default()
            .await
            .context("Cannot reach macOS usbmuxd")?;
        let mut devices = BTreeMap::new();
        for transport in mux.get_devices().await? {
            if matches!(transport.connection_type, Connection::Usb)
                || !devices.contains_key(&transport.udid)
            {
                devices.insert(transport.udid.clone(), transport);
            }
        }
        Ok(devices)
    }

    async fn get(&self, udid: &str) -> Result<Arc<Device>> {
        self.active
            .read()
            .await
            .get(udid)
            .cloned()
            .context("Device is disconnected or unknown")
    }

    pub async fn list(&self) -> Vec<Info> {
        let devices: Vec<_> = self.active.read().await.values().cloned().collect();
        let mut infos = Vec::with_capacity(devices.len());
        for device in devices {
            infos.push(device.info.read().await.clone());
        }
        infos
    }

    pub async fn logs(&self, query: LogQuery) -> Result<Vec<String>> {
        let device = self.get(&query.scope.udid).await?;
        let app = device.app(&query.scope.bundle_id).await?;
        ensure!(
            app.executable.is_some(),
            "Không xác định được executable của app đã chọn"
        );
        let mut logs = device.logs.lock().await;
        if !logs.contains_key(&query.scope.bundle_id)
            && logs.len() >= 8
            && let Some(oldest) = logs
                .iter()
                .min_by_key(|(_, log)| log.last_read)
                .map(|(id, _)| id.clone())
        {
            logs.remove(&oldest);
        }
        let app_logs = logs
            .entry(query.scope.bundle_id)
            .or_insert_with(|| AppLogs {
                last_read: Instant::now(),
                lines: VecDeque::new(),
            });
        app_logs.last_read = Instant::now();
        device.log_interest.notify_one();
        let keyword = query.keyword_filter.unwrap_or_default().to_lowercase();
        Ok(app_logs
            .lines
            .iter()
            .rev()
            .filter(|line| keyword.is_empty() || line.to_lowercase().contains(&keyword))
            .take(query.limit.unwrap_or(100).min(5000))
            .cloned()
            .collect())
    }

    pub async fn screen(
        &self,
        client: &reqwest::Client,
        input: ScreenInput,
    ) -> Result<(String, Option<Value>)> {
        let device = self.get(&input.scope.udid).await?;
        device.app(&input.scope.bundle_id).await?;
        let _session = device.session.lock().await;
        device
            .require_foreground(client, &input.scope.bundle_id)
            .await?;
        let screenshot = device.request(client, "/screenshot", None).await?;
        let image = screenshot
            .as_str()
            .context("WDA returned no screenshot")?
            .to_owned();
        let tree = if input.include_ui_tree {
            let raw = device.request(client, "/source?format=json", None).await?;
            let mut remaining = 1500;
            Some(slim_tree(&raw, &mut remaining, 0).unwrap_or(Value::Null))
        } else {
            None
        };
        device
            .require_foreground(client, &input.scope.bundle_id)
            .await?;
        Ok((image, tree))
    }

    pub async fn interact(&self, client: &reqwest::Client, input: Interaction) -> Result<Value> {
        let device = self.get(&input.scope.udid).await?;
        device.app(&input.scope.bundle_id).await?;
        let (endpoint, payload) = input.command()?;
        let mut session = device.session.lock().await;
        if let Some(id) = session.as_ref() {
            let status = device
                .response(client, &format!("/session/{id}"), None)
                .await?;
            if !status.0.is_success() {
                *session = None;
            }
        }
        if session.is_none() {
            let created = device
                .request(
                    client,
                    "/session",
                    Some(json!({"capabilities": {"alwaysMatch": {}}})),
                )
                .await?;
            let id = created
                .get("sessionId")
                .and_then(Value::as_str)
                .context("WDA returned no session ID")?;
            ensure!(
                id.bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-'),
                "Invalid WDA session ID"
            );
            *session = Some(id.to_owned());
        }
        let id = session.as_deref().context("No WDA session")?;
        if !matches!(input.action, Action::LaunchApp | Action::TerminateApp) {
            device
                .require_foreground(client, &input.scope.bundle_id)
                .await?;
        }
        device
            .request(client, &format!("/session/{id}{endpoint}"), Some(payload))
            .await?;
        Ok(json!({"ok":true}))
    }
}

impl Device {
    async fn run(&self, listener: TcpListener, client: reqwest::Client) {
        tokio::select! {
            _ = self.stop.cancelled() => {},
            _ = async { tokio::join!(self.forward(listener), self.log_loop(), self.probe(&client), self.refresh_apps()); } => {},
        }
    }

    async fn forward(&self, listener: TcpListener) {
        let mut connections = JoinSet::new();
        loop {
            tokio::select! {
                _ = connections.join_next(), if !connections.is_empty() => {},
                accepted = listener.accept(), if connections.len() < 32 => {
                    let Ok((mut local, _)) = accepted else { break };
                    let id = self.transport.device_id;
                    connections.spawn(async move {
                        let connect = async {
                            UsbmuxdConnection::default().await?.connect_to_device(id, 8100, LABEL).await
                        };
                        if let Ok(Ok(remote)) = timeout(Duration::from_secs(4), connect).await
                            && let Some(mut socket) = remote.get_socket()
                        {
                            let _ = tokio::io::copy_bidirectional(&mut local, &mut socket).await;
                        }
                    });
                }
            }
        }
    }

    async fn probe(&self, client: &reqwest::Client) {
        let provider = self.transport.to_provider(UsbmuxdAddr::default(), LABEL);
        loop {
            let ready = self.request(client, "/status", None).await.is_ok();
            self.info.write().await.wda_status = if ready { "Ready" } else { "NotRunning" };
            if self.info.read().await.ios_version.is_none() {
                let metadata = async {
                    let mut lockdown = LockdownClient::connect(&provider).await?;
                    lockdown.get_value(None, None).await
                };
                if let Ok(Ok(values)) = timeout(Duration::from_secs(3), metadata).await
                    && let Some(fields) = values.as_dictionary()
                {
                    let field = |name| {
                        fields
                            .get(name)
                            .and_then(|value| value.as_string())
                            .map(str::to_owned)
                    };
                    let mut info = self.info.write().await;
                    info.name = field("DeviceName");
                    info.ios_version = field("ProductVersion");
                }
            }
            sleep(Duration::from_secs(3)).await;
        }
    }

    async fn app(&self, bundle_id: &str) -> Result<InstalledApp> {
        self.info
            .read()
            .await
            .apps
            .iter()
            .find(|app| app.bundle_id == bundle_id)
            .cloned()
            .with_context(|| {
                format!("App {bundle_id} không có trong danh sách app trên thiết bị đã chọn")
            })
    }

    async fn refresh_apps(&self) {
        let provider = self.transport.to_provider(UsbmuxdAddr::default(), LABEL);
        loop {
            let lookup = async {
                InstallationProxyClient::connect(&provider)
                    .await?
                    .get_apps(Some("User"), None)
                    .await
            };
            let (apps, status) = match timeout(Duration::from_secs(5), lookup).await {
                Ok(Ok(result)) => {
                    let mut apps: Vec<_> = result
                        .into_iter()
                        .filter_map(|(bundle_id, value)| {
                            let info = value.as_dictionary()?;
                            let field = |name| {
                                info.get(name)
                                    .and_then(|value| value.as_string())
                                    .filter(|text| !text.is_empty())
                            };
                            let executable = field("Path").zip(field("CFBundleExecutable")).map(
                                |(path, binary)| format!("{}/{binary}", path.trim_end_matches('/')),
                            );
                            let name = field("CFBundleDisplayName")
                                .or_else(|| field("CFBundleName"))
                                .unwrap_or(&bundle_id)
                                .to_owned();
                            Some(InstalledApp {
                                bundle_id,
                                name,
                                executable,
                            })
                        })
                        .collect();
                    apps.sort_by_cached_key(|app| (app.name.to_lowercase(), app.bundle_id.clone()));
                    (apps, "Ready".into())
                }
                Ok(Err(error)) => (Vec::new(), error.to_string()),
                Err(_) => (Vec::new(), "Hết thời gian tải app đã cài".into()),
            };
            let mut info = self.info.write().await;
            info.apps = apps;
            info.apps_status = status;
            drop(info);
            sleep(Duration::from_secs(12)).await;
        }
    }

    async fn require_foreground(&self, client: &reqwest::Client, bundle_id: &str) -> Result<()> {
        let foreground = self.request(client, "/wda/activeAppInfo", None).await?;
        ensure!(
            foreground.get("bundleId").and_then(Value::as_str) == Some(bundle_id),
            "Open the selected app ({bundle_id}) before using its screen or touch controls"
        );
        Ok(())
    }

    async fn log_loop(&self) {
        let provider = self.transport.to_provider(UsbmuxdAddr::default(), LABEL);
        loop {
            self.log_interest.notified().await;
            if !self.has_log_interest().await {
                continue;
            }
            self.info.write().await.log_status = "Connecting".into();
            let connect = async {
                OsTraceRelayClient::connect(&provider)
                    .await?
                    .start_trace(None)
                    .await
            };
            let result = match timeout(Duration::from_secs(5), connect).await {
                Ok(Ok(mut relay)) => {
                    self.info.write().await.log_status = "Streaming".into();
                    tokio::select! {
                        result = self.collect_app_logs(&mut relay) => result,
                        _ = self.wait_for_log_idle() => Ok(()),
                    }
                }
                Ok(Err(error)) => Err(error.into()),
                Err(error) => Err(error.into()),
            };
            match result {
                Ok(()) => self.info.write().await.log_status = "Idle".into(),
                Err(error) => {
                    self.info.write().await.log_status = error.to_string();
                    sleep(Duration::from_secs(3)).await;
                    self.log_interest.notify_one();
                }
            }
        }
    }

    async fn has_log_interest(&self) -> bool {
        self.logs
            .lock()
            .await
            .values()
            .any(|logs| logs.last_read.elapsed() <= LOG_LEASE)
    }

    async fn wait_for_log_idle(&self) {
        loop {
            sleep(Duration::from_secs(3)).await;
            if !self.has_log_interest().await {
                return;
            }
        }
    }

    async fn collect_app_logs(&self, relay: &mut OsTraceRelayReceiver) -> Result<()> {
        loop {
            let entry = relay.next().await?;
            let info = self.info.read().await;
            let Some(app) = info.apps.iter().find(|app| {
                app.executable
                    .as_deref()
                    .is_some_and(|path| same_executable(&entry.filename, path))
            }) else {
                continue;
            };
            let mut logs = self.logs.lock().await;
            let Some(destination) = logs
                .get_mut(&app.bundle_id)
                .filter(|logs| logs.last_read.elapsed() <= LOG_LEASE)
            else {
                continue;
            };
            let mut line = format!("{} [{:?}] {}", entry.timestamp, entry.level, entry.message);
            line.truncate(line.floor_char_boundary(8192));
            push_bounded(&mut destination.lines, line, 1000);
        }
    }

    async fn response(
        &self,
        client: &reqwest::Client,
        path: &str,
        payload: Option<Value>,
    ) -> Result<(reqwest::StatusCode, Value)> {
        let port = self.info.read().await.local_wda_port;
        let url = format!("http://127.0.0.1:{port}{path}");
        let request = match payload {
            Some(value) => client.post(url).json(&value),
            None => client.get(url),
        };
        let response = request
            .send()
            .await
            .context("WDA unreachable; start the signed runner on the iPhone")?;
        let status = response.status();
        let body = response.json().await.context("Invalid WDA response")?;
        Ok((status, body))
    }

    async fn request(
        &self,
        client: &reqwest::Client,
        path: &str,
        payload: Option<Value>,
    ) -> Result<Value> {
        let (status, body) = self.response(client, path, payload).await?;
        let mut value = body.get("value").cloned().unwrap_or(Value::Null);
        if !status.is_success() || value.get("error").is_some() {
            bail!(
                "WDA {status}: {}",
                value
                    .get("message")
                    .and_then(Value::as_str)
                    .unwrap_or("command failed")
            );
        }
        if path == "/session"
            && value.get("sessionId").is_none()
            && let Some(id) = body.get("sessionId")
        {
            value = json!({"sessionId": id});
        }
        Ok(value)
    }
}

impl Interaction {
    fn command(&self) -> Result<(&'static str, Value)> {
        let coordinate = |value: Option<f64>, name| -> Result<f64> {
            let value = value.with_context(|| format!("Required field: {name}"))?;
            ensure!(
                value.is_finite() && value >= 0.0,
                "Invalid coordinate: {name}"
            );
            Ok(value)
        };
        Ok(match self.action {
            Action::Tap => (
                "/wda/tap",
                json!({"x": coordinate(self.x,"x")?, "y": coordinate(self.y,"y")?}),
            ),
            Action::Swipe => {
                let duration = self.duration.unwrap_or(0.4);
                ensure!(
                    (0.01..=10.0).contains(&duration),
                    "duration must be 0.01–10 seconds"
                );
                (
                    "/wda/dragfromtoforduration",
                    json!({"fromX":coordinate(self.x,"x")?, "fromY":coordinate(self.y,"y")?,
                    "toX":coordinate(self.to_x,"to_x")?, "toY":coordinate(self.to_y,"to_y")?, "duration":duration}),
                )
            }
            Action::Type => {
                let text = self.text.as_deref().context("Required field: text")?;
                ensure!(text.len() <= 8192, "Text exceeds 8 KiB");
                ("/wda/keys", json!({"value":[text]}))
            }
            Action::Home => ("/wda/pressButton", json!({"name":"home"})),
            Action::LaunchApp | Action::TerminateApp => {
                let endpoint = if matches!(self.action, Action::LaunchApp) {
                    "/wda/apps/launch"
                } else {
                    "/wda/apps/terminate"
                };
                (endpoint, json!({"bundleId":self.scope.bundle_id}))
            }
        })
    }
}

fn slim_tree(node: &Value, remaining: &mut usize, depth: usize) -> Option<Value> {
    if *remaining == 0 || depth >= 40 {
        return None;
    }
    let object = node.as_object()?;
    *remaining -= 1;
    let children: Vec<_> = node
        .get("children")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|child| slim_tree(child, remaining, depth + 1))
        .collect();
    let visible = object.get("isVisible").or_else(|| object.get("visible"));
    if children.is_empty() && matches!(visible, Some(Value::Bool(false))) {
        return None;
    }
    let mut compact = serde_json::Map::new();
    for key in [
        "type",
        "name",
        "label",
        "value",
        "rect",
        "frame",
        "visible",
        "isVisible",
    ] {
        if let Some(value) = object.get(key) {
            compact.insert(
                key.into(),
                value.as_str().map_or_else(
                    || value.clone(),
                    |text| json!(text.chars().take(300).collect::<String>()),
                ),
            );
        }
    }
    if !children.is_empty() {
        compact.insert("children".into(), json!(children));
    }
    Some(Value::Object(compact))
}

fn same_executable(reported: &str, installed: &str) -> bool {
    fn normalize(path: &str) -> &str {
        if path.starts_with("/private/var/") {
            &path["/private".len()..]
        } else {
            path
        }
    }
    reported.starts_with('/')
        && installed.starts_with('/')
        && normalize(reported) == normalize(installed)
}

#[cfg(test)]
mod tests {
    use super::same_executable;

    #[test]
    fn app_logs_require_the_same_installed_executable() {
        let joyfit = "/var/containers/Bundle/Application/DEV/Runner.app/Runner";
        assert!(same_executable(joyfit, joyfit));
        assert!(same_executable(
            "/private/var/containers/Bundle/Application/DEV/Runner.app/Runner",
            joyfit
        ));
        assert!(!same_executable(
            "/var/containers/Bundle/Application/PROD/Runner.app/Runner",
            joyfit
        ));
        assert!(!same_executable(
            "/var/containers/Bundle/Application/DEV/Runner.app/PlugIns/Runner",
            joyfit
        ));
        assert!(!same_executable("Runner", joyfit));
        assert!(!same_executable("/usr/libexec/Runner", joyfit));
    }
}
