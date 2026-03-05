use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use std::convert::Infallible;
use std::env;
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls, Statement};

#[derive(Deserialize)]
struct RpcRequest {
    id: Option<serde_json::Value>,
    name: Option<String>,
    args: Option<serde_json::Map<String, serde_json::Value>>,
}

#[derive(Serialize)]
struct RpcResponse {
    #[serde(skip_serializing_if = "Option::is_none")]
    id: Option<serde_json::Value>,
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    result: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

impl RpcResponse {
    fn success(id: Option<serde_json::Value>, result: Option<serde_json::Value>) -> Self {
        Self {
            id,
            ok: true,
            result,
            error: None,
        }
    }
    fn error(id: Option<serde_json::Value>, error: String) -> Self {
        Self {
            id,
            ok: false,
            result: None,
            error: Some(error),
        }
    }
}

struct Database {
    client: Client,
    stmt_transfer: Statement,
    stmt_get_account: Statement,
    stmt_verify: Statement,
}

async fn rpc_seed(
    client: &Client,
    args: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    let count = args
        .get("accounts")
        .and_then(|v| v.as_u64())
        .or_else(|| env::var("SEED_ACCOUNTS").ok().and_then(|s| s.parse().ok()))
        .ok_or("invalid accounts")? as i64;

    let initial: i64 = args
        .get("initialBalance")
        .and_then(|v| {
            v.as_i64()
                .or_else(|| v.as_str().and_then(|s| s.parse().ok()))
        })
        .or_else(|| {
            env::var("SEED_INITIAL_BALANCE")
                .ok()
                .and_then(|s| s.parse().ok())
        })
        .ok_or("invalid initialBalance")?;

    client
        .execute(
            "CREATE TABLE IF NOT EXISTS accounts (id integer PRIMARY KEY, balance bigint NOT NULL)",
            &[],
        )
        .await
        .map_err(|e| e.to_string())?;

    client
        .execute("DELETE FROM accounts", &[])
        .await
        .map_err(|e| e.to_string())?;

    let batch_size = 10_000i64;
    let mut start = 0i64;
    while start < count {
        let end = std::cmp::min(start + batch_size, count);
        let mut query = String::from("INSERT INTO accounts (id, balance) VALUES ");
        let mut param_idx = 1;
        let mut params: Vec<Box<dyn tokio_postgres::types::ToSql + Sync + Send>> = Vec::new();

        for id in start..end {
            if id > start {
                query.push(',');
            }
            query.push_str(&format!("(${}, ${}::bigint)", param_idx, param_idx + 1));
            params.push(Box::new(id as i32));
            params.push(Box::new(initial));
            param_idx += 2;
        }

        let param_refs: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = params
            .iter()
            .map(|p| p.as_ref() as &(dyn tokio_postgres::types::ToSql + Sync))
            .collect();
        client
            .execute(&query, &param_refs)
            .await
            .map_err(|e| e.to_string())?;
        start = end;
    }

    eprintln!("[rust-http] seeded {count} accounts");
    Ok(())
}

async fn rpc_transfer(
    db: &Database,
    args: &serde_json::Map<String, serde_json::Value>,
) -> Result<(), String> {
    let from_id = args
        .get("from")
        .or(args.get("from_id"))
        .and_then(|v| v.as_i64())
        .ok_or("invalid from")? as i32;
    let to_id = args
        .get("to")
        .or(args.get("to_id"))
        .and_then(|v| v.as_i64())
        .ok_or("invalid to")? as i32;
    let amount = args
        .get("amount")
        .and_then(|v| v.as_i64())
        .ok_or("invalid amount")?;

    if from_id == to_id || amount <= 0 {
        return Ok(());
    }

    let rows_affected = db
        .client
        .execute(&db.stmt_transfer, &[&from_id, &to_id, &amount])
        .await
        .map_err(|e| e.to_string())?;

    if rows_affected != 2 {
        return Err("insufficient_funds".into());
    }
    Ok(())
}

async fn rpc_get_account(
    db: &Database,
    args: &serde_json::Map<String, serde_json::Value>,
) -> Result<Option<serde_json::Value>, String> {
    let id = args
        .get("id")
        .and_then(|v| v.as_i64())
        .ok_or("invalid id")? as i32;

    let rows = db
        .client
        .query(&db.stmt_get_account, &[&id])
        .await
        .map_err(|e| e.to_string())?;

    if rows.is_empty() {
        return Ok(None);
    }

    let row = &rows[0];
    let id: i32 = row.get("id");
    let balance: i64 = row.get("balance");
    Ok(Some(
        serde_json::json!({ "id": id, "balance": balance.to_string() }),
    ))
}

async fn rpc_verify(db: &Database) -> Result<serde_json::Value, String> {
    let rows = db
        .client
        .query(&db.stmt_verify, &[])
        .await
        .map_err(|e| e.to_string())?;

    let row = &rows[0];
    let count: i64 = row.get("count");
    let total: i64 = row.get("total");
    let changed: i64 = row.get("changed");

    let initial: i64 = env::var("SEED_INITIAL_BALANCE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let expected = initial * count;
    if total != expected {
        return Err(format!("total={total} expected={expected}"));
    }

    Ok(serde_json::json!({
        "accounts": count.to_string(),
        "total": total.to_string(),
        "changed": changed.to_string(),
    }))
}

async fn handle_rpc(db: &Database, req: RpcRequest) -> RpcResponse {
    let id = req.id;
    let name = match req.name {
        Some(n) => n,
        None => return RpcResponse::error(id, "missing name".into()),
    };
    let args = req.args.unwrap_or_default();

    match name.as_str() {
        "health" => RpcResponse::success(id, Some(serde_json::json!({ "status": "ok" }))),
        "seed" => match rpc_seed(&db.client, &args).await {
            Ok(()) => RpcResponse::success(id, None),
            Err(e) => RpcResponse::error(id, e),
        },
        "transfer" => match rpc_transfer(db, &args).await {
            Ok(()) => RpcResponse::success(id, None),
            Err(e) => RpcResponse::error(id, e),
        },
        "getAccount" => match rpc_get_account(db, &args).await {
            Ok(result) => RpcResponse::success(id, result),
            Err(e) => RpcResponse::error(id, e),
        },
        "verify" => match rpc_verify(db).await {
            Ok(result) => RpcResponse::success(id, Some(result)),
            Err(e) => RpcResponse::error(id, e),
        },
        _ => RpcResponse::error(id, format!("unknown method: {name}")),
    }
}

async fn router(
    req: Request<hyper::body::Incoming>,
    db: Arc<Database>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    match (req.method(), req.uri().path()) {
        (&hyper::Method::GET, "/health") => Ok(Response::new(Full::new(Bytes::from("ok")))),
        (&hyper::Method::POST, "/rpc") => {
            let body = req.collect().await.unwrap().to_bytes();
            let rpc_req: RpcRequest = match serde_json::from_slice(&body) {
                Ok(r) => r,
                Err(_) => {
                    let rsp = RpcResponse::error(None, "invalid json".into());
                    return Ok(Response::builder()
                        .status(StatusCode::BAD_REQUEST)
                        .header("content-type", "application/json")
                        .body(Full::new(Bytes::from(serde_json::to_vec(&rsp).unwrap())))
                        .unwrap());
                }
            };

            let rsp = handle_rpc(&db, rpc_req).await;
            let status = if rsp.ok {
                StatusCode::OK
            } else {
                StatusCode::INTERNAL_SERVER_ERROR
            };

            Ok(Response::builder()
                .status(status)
                .header("content-type", "application/json")
                .body(Full::new(Bytes::from(serde_json::to_vec(&rsp).unwrap())))
                .unwrap())
        }
        _ => Ok(Response::builder()
            .status(StatusCode::NOT_FOUND)
            .body(Full::new(Bytes::from("not found")))
            .unwrap()),
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let pg_url = env::var("PG_URL").expect("PG_URL not set");
    let port: u16 = env::var("PORT")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(4101);

    let (client, connection) = tokio_postgres::connect(&pg_url, NoTls).await?;
    tokio::spawn(async move {
        if let Err(e) = connection.await {
            eprintln!("[rust-http] connection error: {}", e);
        }
    });

    let stmt_transfer = client
        .prepare(
            "WITH locked AS (
            SELECT id, balance FROM accounts WHERE id IN ($1, $2) ORDER BY id FOR UPDATE
        ),
        valid AS (
            SELECT * FROM locked
            WHERE (SELECT count(*) FROM locked) = 2
              AND (SELECT balance FROM locked WHERE id = $1) >= $3::bigint
        )
        UPDATE accounts AS a
        SET balance = CASE
            WHEN a.id = $1 THEN (SELECT balance FROM valid WHERE id = $1) - $3::bigint
            WHEN a.id = $2 THEN (SELECT balance FROM valid WHERE id = $2) + $3::bigint
        END
        FROM valid
        WHERE a.id IN ($1, $2)",
        )
        .await?;

    let stmt_get_account = client
        .prepare("SELECT id, balance FROM accounts WHERE id = $1 LIMIT 1")
        .await?;

    let initial: i64 = env::var("SEED_INITIAL_BALANCE")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    let stmt_verify = client
        .prepare(&format!(
            "SELECT COUNT(*)::bigint AS count, \
             COALESCE(SUM(balance), 0)::bigint AS total, \
             SUM(CASE WHEN balance != {}::bigint THEN 1 ELSE 0 END)::bigint AS changed \
             FROM accounts",
            initial
        ))
        .await?;

    let db = Arc::new(Database {
        client,
        stmt_transfer,
        stmt_get_account,
        stmt_verify,
    });

    let addr = SocketAddr::from(([0, 0, 0, 0], port));
    let listener = TcpListener::bind(addr).await?;
    eprintln!("[rust-http] listening on http://{}", addr);

    loop {
        let (stream, _) = listener.accept().await?;
        let io = TokioIo::new(stream);
        let db = db.clone();

        tokio::task::spawn(async move {
            if let Err(err) = http1::Builder::new()
                .serve_connection(io, service_fn(move |req| router(req, db.clone())))
                .await
            {
                eprintln!("Error serving connection: {:?}", err);
            }
        });
    }
}
