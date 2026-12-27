mod store;

use std::process::ExitCode;
use std::time::Duration;

use clap::Parser;
use dcb_http_gateway::{ServerOptions, Software};

use store::{AxonServer, Connection};

/// Offers the DCB HTTP API in front of Axon Server.
#[derive(Parser)]
#[command(version)]
struct Options {
    /// Where Axon Server listens for gRPC, https:// for TLS
    #[arg(long, env = "DCB_HTTP_AXONSERVER_URL", default_value = "http://127.0.0.1:8124")]
    axonserver: String,

    /// Context with the events, which has to be a DCB context
    #[arg(long, env = "DCB_HTTP_AXONSERVER_CONTEXT", default_value = "default")]
    axonserver_context: String,

    /// Access token of Axon Server
    #[arg(long, env = "DCB_HTTP_AXONSERVER_TOKEN", hide_env_values = true)]
    axonserver_token: Option<String>,

    /// PEM file of the certificate authority that signed Axon Server's
    /// certificate, instead of those the system trusts
    #[arg(long, env = "DCB_HTTP_AXONSERVER_CA")]
    axonserver_ca: Option<String>,

    /// Seconds to wait for an answer of Axon Server
    #[arg(long, env = "DCB_HTTP_AXONSERVER_TIMEOUT", default_value_t = 10)]
    axonserver_timeout: u64,

    #[command(flatten)]
    server: ServerOptions,
}

#[tokio::main]
async fn main() -> ExitCode {
    let options = Options::parse();
    let connection = Connection {
        url: options.axonserver,
        context: options.axonserver_context,
        token: options.axonserver_token,
        ca_path: options.axonserver_ca,
        timeout: Duration::from_secs(options.axonserver_timeout.max(1)),
    };
    let gateway = Software { name: env!("CARGO_PKG_NAME"), version: env!("CARGO_PKG_VERSION") };
    dcb_http_gateway::run(gateway, options.server, AxonServer::connect(connection)).await
}
