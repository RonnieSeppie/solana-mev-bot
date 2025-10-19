use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, RwLock};

use axum::{routing::{get, post}, Router, Json};
use serde::{Deserialize, Serialize};
use tokio::time::{sleep, Duration};

use MEV_Bot_Solana::arbitrage::simulate::simulate_path;
use MEV_Bot_Solana::arbitrage::types::{SwapPath, TokenInArb, TokenInfos, SwapPathResult};
use MEV_Bot_Solana::common::utils::get_tokens_infos;
use MEV_Bot_Solana::markets::pools::load_all_pools;
use MEV_Bot_Solana::arbitrage::calc_arb::{get_markets_arb, calculate_arb};
use MEV_Bot_Solana::markets::types::Market;
use MEV_Bot_Solana::transactions::create_transaction::{create_and_send_swap_transaction, ChainType, SendOrSimulate};

#[derive(Debug, Clone, Serialize, Deserialize)]
struct Config {
    enabled: bool,
    amount_sol: f64, // human SOL
    min_profit_sol: f64,
    execute: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct Metrics {
    last_checked: u64,
    last_profit_sol: f64,
    last_route: Option<Vec<String>>, // pool addresses
}

#[derive(Clone)]
struct AppState {
    config: Arc<RwLock<Config>>, 
    metrics: Arc<RwLock<Metrics>>,
}

#[tokio::main]
async fn main() {
    dotenv::dotenv().ok();
    let state = AppState {
        config: Arc::new(RwLock::new(Config{ enabled: true, amount_sol: 10.0, min_profit_sol: 0.01, execute: false })),
        metrics: Arc::new(RwLock::new(Metrics::default())),
    };

    // Start monitor loop in the same async context to avoid Send/Sync constraints
    let state_clone = state.clone();
    let monitor_fut = run_monitor_loop(state_clone);

    let router = Router::new()
        .route("/api/config", get(get_config).post(set_config))
        .route("/api/metrics", get(get_metrics))
        .route("/", get(get_dashboard))
        .with_state(state);

    let addr: SocketAddr = "0.0.0.0:8088".parse().unwrap();
    println!("HTTP server listening on {}", addr);
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    // Axum Serve implements Future only when awaited directly; run it in a task
    let server_handle = tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
    });
    tokio::select! {
        _ = server_handle => {},
        _ = monitor_fut => {},
    }
}

async fn run_monitor_loop(state: AppState) {
    // Fixed tokens for SOL/USDC
    let tokens = vec![
        TokenInArb{ address: "So11111111111111111111111111111111111111112".to_string(), symbol: "SOL".to_string() },
        TokenInArb{ address: "EPjFWdd5AufqSSqeM2qN1xzybapC8G4wEGGkZwyTDt1v".to_string(), symbol: "USDC".to_string() },
    ];
    let tokens_infos: HashMap<String, TokenInfos> = get_tokens_infos(tokens.clone()).await;

    // Load markets (do not refetch APIs by default)
    let dexs = load_all_pools(false).await;

    // Restrict to SOL/USDC and compute candidate paths (1 or 2 hops)
    let markets = get_markets_arb(false, true, dexs.clone(), tokens.clone()).await;
    let (_sorted, all_paths) = calculate_arb(true, true, markets.clone(), tokens.clone());

    loop {
        let cfg = { state.config.read().unwrap().clone() };
        if !cfg.enabled { sleep(Duration::from_millis(500)).await; continue; }

        let decimals = 9u32; // SOL
        let amount_in: u64 = (cfg.amount_sol * 10f64.powi(decimals as i32)) as u64;

        let mut best: Option<(SwapPath, Vec<Market>, f64, SwapPathResult)> = None;

        for path in &all_paths {
            // Collect markets in path
            let pubkeys: Vec<String> = path.paths.iter().map(|r| r.pool_address.clone()).collect();
            let markets_vec: Vec<Market> = pubkeys.iter().filter_map(|k| markets.get(k)).cloned().collect();
            if markets_vec.len() != path.paths.len() { continue; }

            let (_cache, sims, diff) = simulate_path(amount_in, path.clone(), markets_vec.clone(), tokens_infos.clone(), HashMap::new()).await;
            if sims.len() < path.hops as usize { continue; }
            if diff > 0.0 {
                if let Some((_, _, best_diff, _)) = &best {
                    if &diff <= best_diff { continue; }
                }
                // Build a SwapPathResult for potential execution
                let sp = SwapPathResult{
                    path_id: 0,
                    hops: path.hops,
                    tokens_path: "SOL-USDC-SOL".to_string(),
                    route_simulations: sims.clone(),
                    token_in: tokens[0].address.clone(),
                    token_in_symbol: tokens[0].symbol.clone(),
                    token_out: tokens[0].address.clone(),
                    token_out_symbol: tokens[0].symbol.clone(),
                    amount_in,
                    estimated_amount_out: sims.last().unwrap().estimated_amount_out.clone(),
                    estimated_min_amount_out: sims.last().unwrap().estimated_min_amount_out.clone(),
                    result: diff,
                };
                best = Some((path.clone(), markets_vec.clone(), diff, sp));
            }
        }

        if let Some((path, _markets_vec, diff, sp)) = best {
            let profit_sol = diff as f64 / 10f64.powi(decimals as i32);
            {
                let mut m = state.metrics.write().unwrap();
                m.last_checked = now_ts();
                m.last_profit_sol = profit_sol;
                m.last_route = Some(path.paths.iter().map(|r| r.pool_address.clone()).collect());
            }

            if cfg.execute && profit_sol >= cfg.min_profit_sol {
                // Execute with existing tx builder
                let _ = create_and_send_swap_transaction(SendOrSimulate::Send, ChainType::Mainnet, sp).await;
            }
        } else {
            let mut m = state.metrics.write().unwrap();
            m.last_checked = now_ts();
            m.last_profit_sol = 0.0;
            m.last_route = None;
        }

        sleep(Duration::from_millis(800)).await;
    }
}

fn now_ts() -> u64 { (std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_millis()) as u64 }

async fn get_config(axum::extract::State(state): axum::extract::State<AppState>) -> Json<Config> {
    Json(state.config.read().unwrap().clone())
}

#[derive(Debug, Deserialize)]
struct UpdateConfig { enabled: Option<bool>, amount_sol: Option<f64>, min_profit_sol: Option<f64>, execute: Option<bool> }

async fn set_config(axum::extract::State(state): axum::extract::State<AppState>, Json(body): Json<UpdateConfig>) -> Json<Config> {
    {
        let mut cfg = state.config.write().unwrap();
        if let Some(v) = body.enabled { cfg.enabled = v; }
        if let Some(v) = body.amount_sol { cfg.amount_sol = v; }
        if let Some(v) = body.min_profit_sol { cfg.min_profit_sol = v; }
        if let Some(v) = body.execute { cfg.execute = v; }
    }
    Json(state.config.read().unwrap().clone())
}

async fn get_metrics(axum::extract::State(state): axum::extract::State<AppState>) -> Json<Metrics> {
    Json(state.metrics.read().unwrap().clone())
}

async fn get_dashboard() -> axum::response::Html<String> {
    let html = r#"<!DOCTYPE html>
<html>
<head>
  <meta charset='utf-8' />
  <title>SOL/USDC Arb Monitor</title>
  <style>
    body{font-family:Arial, sans-serif; padding:24px; max-width:900px; margin:auto}
    h1{margin:0 0 16px}
    section{margin:16px 0; padding:12px; border:1px solid #eee; border-radius:8px}
    label{display:block; margin:8px 0 4px}
    input{padding:8px; width:240px}
    button{padding:8px 12px; margin-top:8px}
    code{background:#f7f7f7; padding:4px 6px; border-radius:4px}
  </style>
  <script>
  async function load(){
    const cfg = await (await fetch('/api/config')).json();
    const met = await (await fetch('/api/metrics')).json();
    document.getElementById('enabled').checked = cfg.enabled;
    document.getElementById('amount').value = cfg.amount_sol;
    document.getElementById('minp').value = cfg.min_profit_sol;
    document.getElementById('exec').checked = cfg.execute;
    document.getElementById('profit').textContent = met.last_profit_sol.toFixed(6);
    document.getElementById('route').textContent = met.last_route ? met.last_route.join(' -> ') : 'none';
  }
  async function save(){
    const body = {
      enabled: document.getElementById('enabled').checked,
      amount_sol: parseFloat(document.getElementById('amount').value),
      min_profit_sol: parseFloat(document.getElementById('minp').value),
      execute: document.getElementById('exec').checked
    };
    await fetch('/api/config',{method:'POST', headers:{'Content-Type':'application/json'}, body: JSON.stringify(body)});
    await load();
  }
  setInterval(load, 1000);
  window.onload = load;
  </script>
</head>
<body>
  <h1>SOL/USDC Arbitrage Monitor</h1>
  <section>
    <h3>Configuration</h3>
    <label><input id='enabled' type='checkbox'/> Enabled</label>
    <label>Amount (SOL)</label>
    <input id='amount' type='number' step='0.01' min='0'/>
    <label>Min Profit (SOL)</label>
    <input id='minp' type='number' step='0.000001' min='0'/>
    <label><input id='exec' type='checkbox'/> Execute Trades</label>
    <div><button onclick='save()'>Save</button></div>
  </section>
  <section>
    <h3>Status</h3>
    <div>Last profit: <code id='profit'>0</code> SOL</div>
    <div>Last route: <code id='route'>none</code></div>
  </section>
</body>
</html>"#;
    axum::response::Html(html.to_string())
}
