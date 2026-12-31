mod device;
mod network;

use std::{path::PathBuf, sync::Arc, time::Duration};

use anyhow::{Context, Result};
use axum::{
    Router,
    extract::{Request, State},
    http::{StatusCode, header},
    middleware::{self, Next},
    response::{IntoResponse, Response},
};
use clap::{Args, Parser, Subcommand};
use rmcp::{
    ServiceExt,
    handler::server::wrapper::Parameters,
    model::{CallToolResult, ContentBlock},
    tool, tool_router,
    transport::stdio,
    transport::streamable_http_server::{
        StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
    },
};
use serde_json::json;
use tokio::{net::TcpListener, time::timeout};
use tokio_util::sync::CancellationToken;

#[derive(Parser)]
#[command(version, about = "MCP server for iPhone test devices")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run over standard input and output for a local MCP client.
    Stdio(ProxyOptions),
    /// Serve Streamable HTTP on the local Mac.
    #[command(alias = "start")]
    Http {
        #[arg(long, default_value_t = 7878)]
        port: u16,
        #[arg(long = "no-open", hide = true)]
        _no_open: bool,
        #[command(flatten)]
        proxy: ProxyOptions,
    },
}

#[derive(Args)]
struct ProxyOptions {
    /// Dedicated proxy endpoint for an app on a specific iPhone. Repeat for other pairs.
    #[arg(
        long = "proxy-app",
        value_name = "MAC_IP:PORT,IPHONE_IP,UDID,BUNDLE_ID"
    )]
    proxy_apps: Vec<network::Binding>,
    #[arg(long)]
    capture_bodies: bool,
    #[arg(long)]
    ca_dir: Option<PathBuf>,
}

#[derive(Clone)]
struct App {
    devices: device::Devices,
    network: network::Network,
    client: reqwest::Client,
}

#[derive(Clone)]
struct HttpEndpoint {
    origin: String,
    authority: String,
}

#[derive(Clone)]
struct Agent {
    app: App,
}

#[tool_router(server_handler)]
impl Agent {
    #[tool(
        description = "List connected iPhones, their UDIDs, installed apps, and WebDriverAgent status."
    )]
    async fn list_devices(&self) -> CallToolResult {
        if let Some(error) = self.app.devices.error.read().await.as_ref() {
            return CallToolResult::error(vec![ContentBlock::text(error)]);
        }
        output(self.app.devices.list().await)
    }

    #[tool(
        description = "Take a screenshot and optionally retrieve the accessibility tree when the requested app is foregrounded."
    )]
    async fn get_screen_and_ui(
        &self,
        Parameters(input): Parameters<device::ScreenInput>,
    ) -> CallToolResult {
        match self.app.devices.screen(&self.app.client, input).await {
            Ok((image, tree)) => {
                let mime = if image.starts_with("/9j/") {
                    "image/jpeg"
                } else {
                    "image/png"
                };
                let mut blocks = vec![ContentBlock::image(image, mime)];
                if let Some(tree) = tree {
                    blocks.push(ContentBlock::text(tree.to_string()));
                }
                CallToolResult::success(blocks)
            }
            Err(err) => tool_error(err),
        }
    }

    #[tool(
        description = "Tap, swipe, type, press Home, launch or terminate the selected app on the selected iPhone. Coordinates use iOS screen points."
    )]
    async fn device_interact(
        &self,
        Parameters(input): Parameters<device::Interaction>,
    ) -> CallToolResult {
        match self.app.devices.interact(&self.app.client, input).await {
            Ok(result) => output(result),
            Err(err) => tool_error(err),
        }
    }

    #[tool(
        description = "Start collecting or read recent logs for one iPhone UDID and installed app bundle ID. Call before reproducing a request."
    )]
    async fn get_device_logs(
        &self,
        Parameters(query): Parameters<device::LogQuery>,
    ) -> CallToolResult {
        match self.app.devices.logs(query).await {
            Ok(logs) => output(logs),
            Err(err) => tool_error(err),
        }
    }

    #[tool(
        description = "List recent HTTP(S) requests captured by the dedicated proxy for the supplied iPhone and app."
    )]
    async fn get_network_traffic(
        &self,
        Parameters(query): Parameters<network::Query>,
    ) -> CallToolResult {
        output(self.app.network.query(query).await)
    }

    #[tool(
        description = "Read configuration for an explicitly configured proxy for one app and iPhone, including its temporary credentials."
    )]
    async fn get_proxy_setup_info(
        &self,
        Parameters(scope): Parameters<device::AppScope>,
    ) -> CallToolResult {
        let setup = self.app.network.setup_for(&scope).await;
        output(json!({"proxy":setup}))
    }
}

fn output(data: impl serde::Serialize) -> CallToolResult {
    match serde_json::to_string(&data) {
        Ok(json) => CallToolResult::success(vec![ContentBlock::text(json)]),
        Err(err) => tool_error(err.into()),
    }
}

fn tool_error(err: anyhow::Error) -> CallToolResult {
    CallToolResult::error(vec![ContentBlock::text(format!("{err:#}"))])
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();
    let (proxy, http_port) = match Cli::parse().command {
        Command::Stdio(proxy) => (proxy, None),
        Command::Http { port, proxy, .. } => (proxy, Some(port)),
    };
    let stop = CancellationToken::new();
    let client = reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .connect_timeout(Duration::from_secs(3))
        .timeout(Duration::from_secs(12))
        .build()?;
    let directory = proxy.ca_dir.unwrap_or_else(|| {
        std::env::var_os("HOME")
            .map(PathBuf::from)
            .unwrap_or_else(|| PathBuf::from("."))
            .join(".ios-agent-mcp/ca")
    });
    let network = network::Network::new(directory, proxy.capture_bodies, stop.clone());
    for binding in proxy.proxy_apps {
        network.start(binding).await?;
    }
    let app = App {
        devices: device::Devices::default(),
        network,
        client,
    };
    let discovery = tokio::spawn(app.devices.clone().listen(app.client.clone(), stop.clone()));
    let result = match http_port {
        Some(port) => serve_http(app.clone(), port, stop.clone()).await,
        None => serve_stdio(app.clone(), stop.clone()).await,
    };
    stop.cancel();
    let discovery_result = discovery.await;
    app.network.shutdown().await;
    discovery_result?;
    result
}

async fn serve_stdio(app: App, stop: CancellationToken) -> Result<()> {
    Agent { app }
        .serve_with_ct(stdio(), stop)
        .await?
        .waiting()
        .await?;
    Ok(())
}

async fn serve_http(app: App, port: u16, stop: CancellationToken) -> Result<()> {
    let listener = TcpListener::bind(("127.0.0.1", port))
        .await
        .context("Cannot bind MCP HTTP server; choose another --port")?;
    let authority = listener.local_addr()?.to_string();
    let endpoint = HttpEndpoint {
        origin: format!("http://{authority}"),
        authority,
    };
    let agent_app = app.clone();
    let config = StreamableHttpServerConfig::default()
        .with_cancellation_token(stop.clone())
        .with_allowed_hosts([endpoint.authority.clone()])
        .with_allowed_origins([endpoint.origin.clone()]);
    let mcp = StreamableHttpService::new(
        move || {
            Ok(Agent {
                app: agent_app.clone(),
            })
        },
        Arc::new(LocalSessionManager::default()),
        config,
    );
    let router = Router::new()
        .route_service("/mcp", mcp)
        .layer(middleware::from_fn_with_state(endpoint.clone(), local_only));
    eprintln!("MCP {}/mcp (Ctrl+C to stop)", endpoint.origin);
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let server_stop = stop.clone();
    let mut server = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(server_stop.cancelled_owned())
            .await
    });
    let stopped = tokio::select! {
        _ = stop.cancelled() => None,
        _ = tokio::signal::ctrl_c() => None,
        _ = terminate.recv() => None,
        result = &mut server => Some(result),
    };
    stop.cancel();
    if stopped.is_none() && timeout(Duration::from_secs(2), &mut server).await.is_err() {
        server.abort();
    }
    if let Some(result) = stopped {
        result??;
    }
    Ok(())
}

async fn local_only(
    State(endpoint): State<HttpEndpoint>,
    request: Request,
    next: Next,
) -> Response {
    let headers = request.headers();
    let authority = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
        .or_else(|| request.uri().authority().map(|value| value.as_str()));
    let origin = headers.get(header::ORIGIN);
    if authority != Some(endpoint.authority.as_str())
        || origin.is_some_and(|value| value.as_bytes() != endpoint.origin.as_bytes())
        || headers
            .get("sec-fetch-site")
            .is_some_and(|value| value == "cross-site")
    {
        return StatusCode::FORBIDDEN.into_response();
    }
    let mut response = next.run(request).await;
    response.headers_mut().insert(
        header::CACHE_CONTROL,
        "no-store".parse().expect("static header"),
    );
    response
}
