use anyhow::Result;
use clap::Parser;
use futures::stream::StreamExt;
use futures::SinkExt;
use rand::rngs::SmallRng;
use rand::{distr::Distribution, SeedableRng};
use rand_distr::Zipf;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::time::Instant;
use tokio_tungstenite::tungstenite;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

#[derive(Parser)]
#[command(
    name = "spacetimedb-bench",
    about = "Fair SpacetimeDB benchmark runner"
)]
struct Cli {
    /// Benchmark target(s), comma-separated or "all"
    /// Available: stdb-ts-http, stdb-ts-ws, stdb-rust-http, stdb-rust-ws,
    /// node-http, node-ws, bun-http, bun-ws, rust-http, rust-ws
    #[arg(short, long, default_value = "all")]
    target: String,

    /// Number of accounts to seed
    #[arg(short, long, default_value_t = 100_000)]
    accounts: u32,

    /// Zipf alpha parameter for account selection
    #[arg(long, default_value_t = 1.5)]
    alpha: f32,

    /// Transfer amount per transaction
    #[arg(long, default_value_t = 1)]
    amount: u32,

    /// SpacetimeDB HTTP URL
    #[arg(long, default_value = "http://127.0.0.1:3000")]
    stdb_http_url: String,

    /// SpacetimeDB WebSocket URL
    #[arg(long, default_value = "ws://127.0.0.1:3000")]
    stdb_ws_url: String,

    /// SpacetimeDB TS module name
    #[arg(long, default_value = "bench-ts")]
    stdb_ts_module: String,

    /// SpacetimeDB Rust module name
    #[arg(long, default_value = "bench-rust")]
    stdb_rust_module: String,

    /// Node.js HTTP server URL
    #[arg(long, default_value = "http://127.0.0.1:4101")]
    node_http_url: String,

    /// Node.js WebSocket server URL
    #[arg(long, default_value = "ws://127.0.0.1:4201")]
    node_ws_url: String,

    /// Bun HTTP server URL
    #[arg(long, default_value = "http://127.0.0.1:4102")]
    bun_http_url: String,

    /// Bun WebSocket server URL
    #[arg(long, default_value = "ws://127.0.0.1:4202/ws")]
    bun_ws_url: String,

    /// Rust HTTP server URL
    #[arg(long, default_value = "http://127.0.0.1:4103")]
    rust_http_url: String,

    /// Rust WebSocket server URL
    #[arg(long, default_value = "ws://127.0.0.1:4203/ws")]
    rust_ws_url: String,

    /// Skip seeding (assume already seeded)
    #[arg(long, default_value_t = false)]
    skip_seed: bool,

    /// rlt benchmark options (concurrency, duration, output format, etc.)
    #[command(flatten)]
    bench: rlt::cli::BenchCli,
}

// ============================================================================
// RPC types
// ============================================================================

#[derive(Serialize)]
struct TransferArgs {
    from: u32,
    to: u32,
    amount: u32,
}

#[derive(Serialize)]
struct RpcRequest {
    name: &'static str,
    args: TransferArgs,
}

#[derive(Deserialize)]
struct RpcResponse {
    #[serde(default)]
    ok: bool,
    #[serde(default)]
    error: Option<String>,
}

#[derive(Deserialize, Debug)]
struct BenchSummary {
    success_ratio: f64,
    iters: BenchItersSummary,
}

#[derive(Deserialize, Debug)]
struct BenchItersSummary {
    rate: f64,
}

#[derive(Deserialize, Debug)]
struct BenchLatencyStats {
    mean: f64,
    max: f64,
}

#[derive(Deserialize, Debug)]
struct BenchLatency {
    stats: BenchLatencyStats,
    percentiles: std::collections::BTreeMap<String, f64>,
}

#[derive(Deserialize, Debug)]
struct BenchReportJson {
    summary: BenchSummary,
    latency: Option<BenchLatency>,
}

struct FinalReport {
    target: String,
    tps: f64,
    mean: Option<f64>,
    p50: Option<f64>,
    p90: Option<f64>,
    p95: Option<f64>,
    p99: Option<f64>,
    max: Option<f64>,
    success_ratio: f64,
}

fn pick_two_distinct(rng: &mut SmallRng, dist: &Zipf<f32>, accounts: u32) -> Option<(u32, u32)> {
    let a = dist.sample(rng) as u32;
    let mut b = dist.sample(rng) as u32;
    let mut spins = 0;
    while a == b && spins < 32 {
        b = dist.sample(rng) as u32;
        spins += 1;
    }
    if a >= accounts || b >= accounts || a == b {
        None
    } else {
        Some((a, b))
    }
}

fn make_transfers(accounts: u32, alpha: f32, count: usize) -> Vec<(u32, u32)> {
    let dist = Zipf::new(accounts as f32, alpha).unwrap();
    let mut rng = SmallRng::seed_from_u64(0x12345678);
    (0..count * 2)
        .filter_map(|_| pick_two_distinct(&mut rng, &dist, accounts))
        .take(count)
        .collect()
}

#[derive(Clone, Copy, PartialEq)]
enum Transport {
    Http,
    WebSocket,
    StdbHttp,
    StdbWs,
}

#[derive(Clone)]
struct BenchJob {
    transport: Transport,
    url: String,
    stdb_module: Option<String>,
    transfers: Arc<Vec<(u32, u32)>>,
    amount: u32,
    client: reqwest::Client,
    concurrency: u32,
}

enum JobContext {
    Http {
        rpc_url: String,
        idx: usize,
    },
    Ws {
        ws_conn: tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        idx: usize,
        req_id: u64,
    },
    StdbHttp {
        call_url: String,
        idx: usize,
    },
    StdbWs {
        ws_conn: tokio_tungstenite::WebSocketStream<
            tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
        >,
        idx: usize,
        req_id: u64,
    },
}

#[async_trait::async_trait]
impl rlt::BenchSuite for BenchJob {
    type WorkerState = JobContext;

    async fn state(&self, worker_id: u32) -> Result<Self::WorkerState> {
        let transfers_per_worker = self.transfers.len() / self.concurrency as usize;
        let start_idx = worker_id as usize * transfers_per_worker;

        match self.transport {
            Transport::Http => Ok(JobContext::Http {
                rpc_url: format!("{}/rpc", self.url),
                idx: start_idx,
            }),
            Transport::WebSocket => {
                let (ws_conn, _) = tokio_tungstenite::connect_async(&self.url).await?;
                Ok(JobContext::Ws {
                    ws_conn,
                    idx: start_idx,
                    req_id: 0,
                })
            }
            Transport::StdbHttp => Ok(JobContext::StdbHttp {
                call_url: format!(
                    "{}/v1/database/{}/call/transfer",
                    self.url,
                    self.stdb_module.as_deref().unwrap()
                ),
                idx: start_idx,
            }),
            Transport::StdbWs => {
                let connect_url = format!(
                    "{}/v1/database/{}/subscribe",
                    self.url,
                    self.stdb_module.as_deref().unwrap()
                );
                let mut request = connect_url.into_client_request().unwrap();
                request.headers_mut().insert(
                    "Sec-WebSocket-Protocol",
                    "v1.json.spacetimedb".parse().unwrap(),
                );
                let (mut ws_conn, _) = tokio_tungstenite::connect_async(request).await?;
                // Consume initial identity token
                let _ = ws_conn.next().await;
                Ok(JobContext::StdbWs {
                    ws_conn,
                    idx: start_idx,
                    req_id: 0,
                })
            }
        }
    }

    async fn bench(
        &mut self,
        ctx: &mut Self::WorkerState,
        _info: &rlt::IterInfo,
    ) -> Result<rlt::IterReport> {
        let t = Instant::now();
        match ctx {
            JobContext::Http { rpc_url, idx } => {
                let (from, to) = self.transfers[*idx % self.transfers.len()];
                *idx += 1;
                let body = RpcRequest {
                    name: "transfer",
                    args: TransferArgs {
                        from,
                        to,
                        amount: self.amount,
                    },
                };
                let _resp = self
                    .client
                    .post(rpc_url.as_str())
                    .json(&body)
                    .send()
                    .await?;
                Ok(rlt::IterReport {
                    duration: t.elapsed(),
                    status: rlt::Status::success(200),
                    bytes: 0,
                    items: 1,
                })
            }
            JobContext::Ws {
                ws_conn,
                idx,
                req_id,
            } => {
                let (from, to) = self.transfers[*idx % self.transfers.len()];
                *idx += 1;
                *req_id += 1;
                let msg = serde_json::json!({
                    "id": *req_id,
                    "name": "transfer",
                    "args": { "from": from, "to": to, "amount": self.amount }
                });
                ws_conn
                    .send(tungstenite::Message::Text(msg.to_string().into()))
                    .await?;
                if let Some(Ok(tungstenite::Message::Text(text))) = ws_conn.next().await {
                    let rsp = serde_json::from_str::<RpcResponse>(&text)?;
                    if rsp.ok {
                        Ok(rlt::IterReport {
                            duration: t.elapsed(),
                            status: rlt::Status::success(200),
                            bytes: 0,
                            items: 1,
                        })
                    } else {
                        anyhow::bail!(rsp.error.unwrap_or_else(|| "unknown error".into()));
                    }
                } else {
                    anyhow::bail!("WS receive failed");
                }
            }
            JobContext::StdbHttp { call_url, idx } => {
                let (from, to) = self.transfers[*idx % self.transfers.len()];
                *idx += 1;
                let body = serde_json::json!([from, to, self.amount]);
                let _resp = self
                    .client
                    .post(call_url.as_str())
                    .json(&body)
                    .send()
                    .await?;
                Ok(rlt::IterReport {
                    duration: t.elapsed(),
                    status: rlt::Status::success(200),
                    bytes: 0,
                    items: 1,
                })
            }
            JobContext::StdbWs {
                ws_conn,
                idx,
                req_id,
            } => {
                let (from, to) = self.transfers[*idx % self.transfers.len()];
                *idx += 1;
                *req_id += 1;
                let args_json = serde_json::json!([from, to, self.amount]).to_string();
                let msg = serde_json::json!({
                    "CallReducer": {
                        "reducer": "transfer",
                        "args": args_json,
                        "request_id": *req_id as u32,
                        "flags": 0,
                    }
                });
                ws_conn
                    .send(tungstenite::Message::Text(msg.to_string().into()))
                    .await?;
                loop {
                    match ws_conn.next().await {
                        Some(Ok(tungstenite::Message::Text(text))) => {
                            if text.contains("TransactionUpdate") {
                                return Ok(rlt::IterReport {
                                    duration: t.elapsed(),
                                    status: rlt::Status::success(200),
                                    bytes: 0,
                                    items: 1,
                                });
                            } else if text.contains("SubscriptionError") {
                                anyhow::bail!("STDB WS error: {}", text);
                            }
                        }
                        Some(Ok(_)) => continue,
                        _ => anyhow::bail!("STDB WS closed"),
                    }
                }
            }
        }
    }
}

async fn seed_http(client: &reqwest::Client, url: &str, accounts: u32, initial_balance: i64) {
    let http_url = if url.starts_with("ws://") {
        url.replace("ws://", "http://")
            .replace(":4201", ":4101")
            .replace(":4202", ":4102")
            .replace(":4203", ":4103")
    } else {
        url.to_string()
    };

    // Remove path if present (e.g. /ws or /rpc) to get base URL
    let base_url = if let Some(idx) = http_url[7..].find('/') {
        &http_url[..idx + 7]
    } else {
        &http_url
    };

    let rpc_url = format!("{}/rpc", base_url);
    let body = serde_json::json!({
        "name": "seed",
        "args": { "accounts": accounts, "initialBalance": initial_balance }
    });
    let res = client.post(&rpc_url).json(&body).send().await;
    match res {
        Ok(resp) if resp.status().is_success() => {
            eprintln!("  seeded via {}", http_url);
        }
        Ok(resp) => {
            let text = resp.text().await.unwrap_or_default();
            eprintln!("  seed failed at {}: {}", http_url, text);
        }
        Err(e) => eprintln!("  seed failed at {}: {}", http_url, e),
    }
}

async fn seed_stdb_http(
    client: &reqwest::Client,
    base_url: &str,
    module: &str,
    accounts: u32,
    initial_balance: i64,
) {
    let call_url = format!("{}/v1/database/{}/call/seed", base_url, module);
    let body = serde_json::json!([accounts, initial_balance]);
    let res = client.post(&call_url).json(&body).send().await;
    match res {
        Ok(resp) if resp.status().is_success() => {
            eprintln!("  seeded SpacetimeDB module {}", module);
        }
        Ok(resp) => {
            let text = resp.text().await.unwrap_or_default();
            eprintln!("  STDB seed failed for {}: {}", module, text);
        }
        Err(e) => eprintln!("  STDB seed failed for {}: {}", module, e),
    }
}

const ALL_TARGETS: &[&str] = &[
    "node-http",
    "stdb-ts-http",
    "bun-http",
    "node-ws",
    "stdb-ts-ws",
    "bun-ws",
    "rust-http",
    "stdb-rust-http",
    "rust-ws",
    "stdb-rust-ws",
];

fn resolve_target(cli: &Cli, name: &str) -> Result<(Transport, String, Option<String>)> {
    match name {
        "stdb-ts-http" => Ok((
            Transport::StdbHttp,
            cli.stdb_http_url.clone(),
            Some(cli.stdb_ts_module.clone()),
        )),
        "stdb-ts-ws" => Ok((
            Transport::StdbWs,
            cli.stdb_ws_url.clone(),
            Some(cli.stdb_ts_module.clone()),
        )),
        "stdb-rust-http" => Ok((
            Transport::StdbHttp,
            cli.stdb_http_url.clone(),
            Some(cli.stdb_rust_module.clone()),
        )),
        "stdb-rust-ws" => Ok((
            Transport::StdbWs,
            cli.stdb_ws_url.clone(),
            Some(cli.stdb_rust_module.clone()),
        )),
        "node-http" => Ok((Transport::Http, cli.node_http_url.clone(), None)),
        "node-ws" => Ok((Transport::WebSocket, cli.node_ws_url.clone(), None)),
        "bun-http" => Ok((Transport::Http, cli.bun_http_url.clone(), None)),
        "bun-ws" => Ok((Transport::WebSocket, cli.bun_ws_url.clone(), None)),
        "rust-http" => Ok((Transport::Http, cli.rust_http_url.clone(), None)),
        "rust-ws" => Ok((Transport::WebSocket, cli.rust_ws_url.clone(), None)),
        other => anyhow::bail!(
            "Unknown target '{}'. Available: {}, all",
            other,
            ALL_TARGETS.join(", ")
        ),
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();

    let concurrency = cli.bench.concurrency.get() as usize;
    let client = reqwest::Client::builder()
        .pool_max_idle_per_host(concurrency)
        .build()?;

    // Expand target list
    let target_names: Vec<&str> = if cli.target == "all" {
        ALL_TARGETS.to_vec()
    } else {
        cli.target.split(',').collect()
    };

    // Pre-compute transfer pairs once
    eprintln!("Pre-computing transfer pairs (Zipf alpha={})...", cli.alpha);
    let transfers = Arc::new(make_transfers(cli.accounts, cli.alpha, 5_000_000));
    eprintln!("  {} pairs ready", transfers.len());

    let mut final_reports: Vec<FinalReport> = Vec::new();

    for target_name in &target_names {
        let target_name = target_name.trim();
        let (transport, url, stdb_module) = resolve_target(&cli, target_name)?;

        // Seed
        if !cli.skip_seed {
            let initial_balance: i64 = 10_000_000;
            eprintln!("\nSeeding {} accounts for {}...", cli.accounts, target_name);
            match transport {
                Transport::Http | Transport::WebSocket => {
                    seed_http(&client, &url, cli.accounts, initial_balance).await;
                }
                Transport::StdbHttp => {
                    seed_stdb_http(
                        &client,
                        &url,
                        stdb_module.as_deref().unwrap(),
                        cli.accounts,
                        initial_balance,
                    )
                    .await;
                }
                Transport::StdbWs => {
                    seed_stdb_http(
                        &client,
                        &cli.stdb_http_url,
                        stdb_module.as_deref().unwrap(),
                        cli.accounts,
                        initial_balance,
                    )
                    .await;
                }
            }
        }

        eprintln!("\n▶ {}", target_name);

        let job = BenchJob {
            transport,
            url,
            stdb_module,
            transfers: transfers.clone(),
            amount: cli.amount,
            client: client.clone(),
            concurrency: concurrency as u32,
        };

        let mut bench_opts = cli.bench.clone();
        bench_opts.quiet = true;
        bench_opts.output = rlt::cli::ReportFormat::Json;

        let tmp_file = std::env::temp_dir().join(format!("bench_{}.json", target_name));
        bench_opts.output_file = Some(tmp_file.clone());

        if let Err(e) = rlt::cli::run(bench_opts, job).await {
            eprintln!("  ✗ Error during benchmark: {}", e);
        }

        // Read the result
        if let Ok(content) = std::fs::read_to_string(&tmp_file) {
            if let Ok(report) = serde_json::from_str::<BenchReportJson>(&content) {
                let mean = report.latency.as_ref().map(|l| l.stats.mean);
                let p50 = report
                    .latency
                    .as_ref()
                    .and_then(|l| l.percentiles.get("p50").copied());
                let p90 = report
                    .latency
                    .as_ref()
                    .and_then(|l| l.percentiles.get("p90").copied());
                let p95 = report
                    .latency
                    .as_ref()
                    .and_then(|l| l.percentiles.get("p95").copied());
                let p99 = report
                    .latency
                    .as_ref()
                    .and_then(|l| l.percentiles.get("p99").copied());
                let max = report.latency.as_ref().map(|l| l.stats.max);

                final_reports.push(FinalReport {
                    target: target_name.to_string(),
                    tps: report.summary.iters.rate,
                    mean,
                    p50,
                    p90,
                    p95,
                    p99,
                    max,
                    success_ratio: report.summary.success_ratio,
                });
            } else {
                eprintln!("  ⚠ Failed to parse JSON report");
            }
            let _ = std::fs::remove_file(tmp_file);
        } else {
            eprintln!("  ⚠ No report generated");
        }
    }

    // Print summary table
    fn ms(val: Option<f64>) -> String {
        if let Some(v) = val {
            format!("{:.2}ms", v * 1000.0)
        } else {
            "-".to_string()
        }
    }

    println!("\n\n====== BENCHMARK SUMMARY ======");
    println!("| Target | TPS | Mean | p50 | p90 | p95 | p99 | Max | Success % |");
    println!("|--------|-----|------|-----|-----|-----|-----|-----|-----------|");
    for r in &final_reports {
        println!(
            "| {} | {:.2} | {} | {} | {} | {} | {} | {} | {:.2}% |",
            r.target,
            r.tps,
            ms(r.mean),
            ms(r.p50),
            ms(r.p90),
            ms(r.p95),
            ms(r.p99),
            ms(r.max),
            r.success_ratio * 100.0
        );
    }
    println!("===============================\n");

    Ok(())
}
