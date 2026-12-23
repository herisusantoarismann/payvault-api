use std::net::SocketAddr;
use std::sync::{atomic::AtomicBool, Arc, LazyLock};
use std::time::Duration;

use payvault_api::{
    build_app,
    config::{AppState, Config},
    infra::{
        cache::clear_l1_cache, circuit_breaker::CircuitBreaker, hmac::sign_hmac_sha256,
        order_events::OrderEventHub,
    },
    services::worker::{drain_outbox, reconcile_stale_orders, OUTBOX_BATCH_SIZE},
};
use reqwest::{header, Client};
use serde_json::{json, Value};
use sqlx::{postgres::PgPoolOptions, PgPool};
use tokio::{
    net::TcpListener,
    sync::{Mutex, Notify},
};
use uuid::Uuid;

static TEST_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

const TEST_ACCESS_SECRET: &str = "integration-test-access-secret-min-32-chars";
const TEST_REFRESH_SECRET: &str = "integration-test-refresh-secret-min-32-chars";
const TEST_HMAC_SECRET: &str = "integration-test-webhook-hmac-secret";

struct TestEnv {
    base_url: String,
    db: PgPool,
    state: AppState,
    _server: tokio::task::JoinHandle<()>,
}

impl Drop for TestEnv {
    fn drop(&mut self) {
        self._server.abort();
    }
}

async fn setup() -> TestEnv {
    setup_with_gateway_urls(None, None).await
}

async fn setup_with_gateway(gateway_charge_url: Option<String>) -> TestEnv {
    setup_with_gateway_urls(gateway_charge_url, None).await
}

async fn setup_with_gateway_urls(
    gateway_charge_url: Option<String>,
    gateway_status_url: Option<String>,
) -> TestEnv {
    dotenvy::dotenv().ok();

    let database_url = std::env::var("DATABASE_TEST_URL").unwrap_or_else(|_| {
        "postgres://payvault:payvault_dev_password@127.0.0.1:5433/payvault_test".to_string()
    });
    let redis_url =
        std::env::var("REDIS_TEST_URL").unwrap_or_else(|_| "redis://127.0.0.1:6379/1".to_string());

    let db = PgPoolOptions::new()
        .max_connections(25)
        .connect(&database_url)
        .await
        .expect("connect to payvault_test");

    sqlx::query(
        "TRUNCATE order_items, orders, idempotency_keys, outbox_events, ledger_entries, accounts, products, users RESTART IDENTITY CASCADE",
    )
    .execute(&db)
    .await
    .expect("truncate test tables");

    sqlx::query("UPDATE ledger_audit_state SET last_entry_id = 0, running_sum = 0, updated_at = NOW() WHERE id = 1")
        .execute(&db)
        .await
        .expect("reset ledger audit state");

    let redis_client = redis::Client::open(redis_url.as_str()).expect("open redis test client");
    let mut redis = redis::aio::ConnectionManager::new(redis_client)
        .await
        .expect("connect to redis test db");
    let _: () = redis::cmd("FLUSHDB")
        .query_async(&mut redis)
        .await
        .expect("flush test redis db");
    clear_l1_cache();

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().expect("read local addr");
    let base_url = format!("http://{addr}");

    let config = Config {
        app_host: "127.0.0.1".to_string(),
        app_port: addr.port(),
        database_url,
        redis_url,
        db_max_connections: 25,
        run_migrations: false,
        jwt_access_secret: TEST_ACCESS_SECRET.to_string(),
        jwt_refresh_secret: TEST_REFRESH_SECRET.to_string(),
        webhook_hmac_secret: TEST_HMAC_SECRET.to_string(),
        payment_gateway_url: gateway_charge_url
            .unwrap_or_else(|| format!("{base_url}/mock/gateway/charge")),
        payment_gateway_status_url: gateway_status_url
            .unwrap_or_else(|| format!("{base_url}/mock/gateway/status")),
        allowed_origin: "http://localhost:3000".to_string(),
        enable_mock_gateway: true,
        trusted_proxies: Vec::new(),
    };
    config.validate().expect("valid test config");

    let state = AppState {
        config,
        db: db.clone(),
        redis,
        is_shutting_down: Arc::new(AtomicBool::new(false)),
        http: Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .expect("build reqwest client"),
        gateway_cb: CircuitBreaker::new("payment_gateway", 5, Duration::from_secs(30)),
        order_events: OrderEventHub::default(),
    };

    let server_state = state.clone();
    let server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            build_app(server_state).into_make_service_with_connect_info::<SocketAddr>(),
        )
        .await;
    });

    TestEnv {
        base_url,
        db,
        state,
        _server: server,
    }
}

async fn register_and_login(
    client: &Client,
    base_url: &str,
    email: &str,
    password: &str,
) -> (Uuid, Uuid, String) {
    let reg = client
        .post(format!("{base_url}/api/auth/register"))
        .json(&json!({ "email": email, "password": password }))
        .send()
        .await
        .expect("register request");
    assert_eq!(reg.status().as_u16(), 201);
    let reg_json: Value = reg.json().await.expect("register json");
    let user_id = Uuid::parse_str(reg_json["data"]["id"].as_str().unwrap()).unwrap();
    let account_id = Uuid::parse_str(reg_json["data"]["account"]["id"].as_str().unwrap()).unwrap();

    let login = client
        .post(format!("{base_url}/api/auth/login"))
        .json(&json!({ "email": email, "password": password }))
        .send()
        .await
        .expect("login request");
    assert_eq!(login.status().as_u16(), 200);

    let cookie_header = login
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .filter_map(|s| s.split(';').next())
        .collect::<Vec<_>>()
        .join("; ");

    (user_id, account_id, cookie_header)
}

#[tokio::test]
async fn checkout_concurrency_prevents_overselling() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Limited GPU', 100000, 2)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid, _aid, cookie) =
        register_and_login(&client, &env.base_url, "race@test.local", "StrongPass123!").await;

    let mut handles = Vec::new();
    for _ in 0..20 {
        let c = client.clone();
        let url = format!("{}/api/checkout", env.base_url);
        let ck = cookie.clone();
        handles.push(tokio::spawn(async move {
            c.post(url)
                .header(header::COOKIE, ck)
                .header("Idempotency-Key", Uuid::new_v4().to_string())
                .json(&json!({
                    "items": [{ "product_id": 1, "qty": 1 }],
                    "expected_total": 100000
                }))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }));
    }

    let mut statuses = Vec::new();
    for h in handles {
        statuses.push(h.await.unwrap());
    }

    let ok_count = statuses.iter().filter(|&&s| s == 201).count();
    let bad_count = statuses.iter().filter(|&&s| s == 400).count();
    let final_stock: i32 = sqlx::query_scalar("SELECT stock FROM products WHERE id = 1")
        .fetch_one(&env.db)
        .await
        .unwrap();

    assert_eq!(ok_count, 2, "statuses: {statuses:?}");
    assert_eq!(bad_count, 18, "statuses: {statuses:?}");
    assert_eq!(final_stock, 0);
}

#[tokio::test]
async fn checkout_reverse_order_causes_zero_deadlocks() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    sqlx::query(
        "INSERT INTO products (name, price_idr, stock) VALUES ('Item A', 10000, 50), ('Item B', 20000, 50)",
    )
    .execute(&env.db)
    .await
    .unwrap();

    let (_uid, _aid, cookie) =
        register_and_login(&client, &env.base_url, "dl@test.local", "StrongPass123!").await;

    let mut handles = Vec::new();
    for i in 0..20 {
        let c = client.clone();
        let url = format!("{}/api/checkout", env.base_url);
        let ck = cookie.clone();
        let items = if i % 2 == 0 {
            json!([{ "product_id": 1, "qty": 1 }, { "product_id": 2, "qty": 1 }])
        } else {
            json!([{ "product_id": 2, "qty": 1 }, { "product_id": 1, "qty": 1 }])
        };
        handles.push(tokio::spawn(async move {
            c.post(url)
                .header(header::COOKIE, ck)
                .header("Idempotency-Key", Uuid::new_v4().to_string())
                .json(&json!({ "items": items, "expected_total": 30000 }))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }));
    }

    for h in handles {
        assert_eq!(h.await.unwrap(), 201);
    }
}

#[tokio::test]
async fn checkout_idempotency_replay_and_422_on_different_payload() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Mouse', 50000, 10)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid, _aid, cookie) =
        register_and_login(&client, &env.base_url, "idem@test.local", "StrongPass123!").await;

    let key = Uuid::new_v4().to_string();
    let payload = json!({
        "items": [{ "product_id": 1, "qty": 1 }],
        "expected_total": 50000
    });

    let r1 = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie)
        .header("Idempotency-Key", &key)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(r1.status().as_u16(), 201);
    let b1: Value = r1.json().await.unwrap();

    let r2 = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie)
        .header("Idempotency-Key", &key)
        .json(&payload)
        .send()
        .await
        .unwrap();
    assert_eq!(r2.status().as_u16(), 201);
    let b2: Value = r2.json().await.unwrap();
    assert_eq!(b1["data"]["id"], b2["data"]["id"]);

    let r3 = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie)
        .header("Idempotency-Key", &key)
        .json(&json!({
            "items": [{ "product_id": 1, "qty": 2 }],
            "expected_total": 100000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(r3.status().as_u16(), 422);
}

#[tokio::test]
async fn anti_idor_on_orders_cancel_stream_and_wallet() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Keyboard', 250000, 10)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid_a, _aid_a, cookie_a) =
        register_and_login(&client, &env.base_url, "alice@test.local", "StrongPass123!").await;
    let (_uid_b, _aid_b, cookie_b) =
        register_and_login(&client, &env.base_url, "bob@test.local", "StrongPass123!").await;

    let co = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie_a)
        .header("Idempotency-Key", Uuid::new_v4().to_string())
        .json(&json!({
            "items": [{ "product_id": 1, "qty": 1 }],
            "expected_total": 250000
        }))
        .send()
        .await
        .unwrap();
    assert_eq!(co.status().as_u16(), 201);
    let co_json: Value = co.json().await.unwrap();
    let order_id = co_json["data"]["id"].as_str().unwrap();

    let bob_orders: Value = client
        .get(format!("{}/api/orders", env.base_url))
        .header(header::COOKIE, &cookie_b)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bob_orders["data"]["items"].as_array().unwrap().len(), 0);

    let bob_cancel = client
        .post(format!("{}/api/orders/{order_id}/cancel", env.base_url))
        .header(header::COOKIE, &cookie_b)
        .header(header::IF_MATCH, "2")
        .send()
        .await
        .unwrap();
    assert_eq!(bob_cancel.status().as_u16(), 404);

    let bob_stream = client
        .get(format!("{}/api/orders/{order_id}/stream", env.base_url))
        .header(header::COOKIE, &cookie_b)
        .send()
        .await
        .unwrap();
    assert_eq!(bob_stream.status().as_u16(), 404);

    let bob_wallet: Value = client
        .get(format!("{}/api/wallet", env.base_url))
        .header(header::COOKIE, &cookie_b)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(bob_wallet["data"]["balance"].as_i64().unwrap(), 0);
}

#[tokio::test]
async fn webhook_rejects_fake_hmac_and_records_outbox_on_paid() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Monitor', 1500000, 5)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid, _aid, cookie) =
        register_and_login(&client, &env.base_url, "wh@test.local", "StrongPass123!").await;

    let co: Value = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie)
        .header("Idempotency-Key", Uuid::new_v4().to_string())
        .json(&json!({
            "items": [{ "product_id": 1, "qty": 1 }],
            "expected_total": 1500000
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let order_id = co["data"]["id"].as_str().unwrap();

    let raw = serde_json::to_vec(&json!({
        "order_id": order_id,
        "event": "PAID",
        "amount": 1500000
    }))
    .unwrap();

    let fake_res = client
        .post(format!("{}/api/webhooks/payment", env.base_url))
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Signature", "0000deadbeef")
        .body(raw.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(fake_res.status().as_u16(), 401);

    let sig = sign_hmac_sha256(TEST_HMAC_SECRET.as_bytes(), &raw);
    let ok_res = client
        .post(format!("{}/api/webhooks/payment", env.base_url))
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Signature", &sig)
        .body(raw.clone())
        .send()
        .await
        .unwrap();
    assert_eq!(ok_res.status().as_u16(), 200);

    let replay_res = client
        .post(format!("{}/api/webhooks/payment", env.base_url))
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Signature", &sig)
        .body(raw)
        .send()
        .await
        .unwrap();
    assert_eq!(replay_res.status().as_u16(), 200);

    let outbox_count: i64 = sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM outbox_events")
        .fetch_one(&env.db)
        .await
        .unwrap();
    let order_status: String = sqlx::query_scalar("SELECT status FROM orders WHERE id = $1")
        .bind(Uuid::parse_str(order_id).unwrap())
        .fetch_one(&env.db)
        .await
        .unwrap();
    assert_eq!(order_status, "PAID");
    assert_eq!(outbox_count, 1);
}

#[tokio::test]
async fn wallet_transfer_keeps_ledger_sum_zero_and_prevents_deadlock() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    let (uid_a, acc_a, cookie_a) =
        register_and_login(&client, &env.base_url, "wa@test.local", "StrongPass123!").await;
    let (uid_b, acc_b, cookie_b) =
        register_and_login(&client, &env.base_url, "wb@test.local", "StrongPass123!").await;

    let sys_acc: Uuid = sqlx::query_scalar(
        "INSERT INTO accounts (user_id, account_type, cached_balance) VALUES (NULL, 'SYSTEM_CLEARING', -200000) RETURNING id",
    )
    .fetch_one(&env.db)
    .await
    .unwrap();

    for (acc, ref_id) in [(acc_a, "seed-a"), (acc_b, "seed-b")] {
        let tx_id = Uuid::new_v4();
        sqlx::query(
            "INSERT INTO ledger_entries (transaction_id, account_id, amount, entry_type, reference_id) VALUES ($1, $2, -100000, 'TOPUP_OUT', $4), ($1, $3, 100000, 'TOPUP_IN', $4)",
        )
        .bind(tx_id)
        .bind(sys_acc)
        .bind(acc)
        .bind(ref_id)
        .execute(&env.db)
        .await
        .unwrap();
        sqlx::query("UPDATE accounts SET cached_balance = cached_balance + 100000 WHERE id = $1")
            .bind(acc)
            .execute(&env.db)
            .await
            .unwrap();
    }

    let mut handles = Vec::new();
    for i in 0..20 {
        let c = client.clone();
        let url = format!("{}/api/wallet/transfer", env.base_url);
        let (ck, to_uid) = if i % 2 == 0 {
            (cookie_a.clone(), uid_b)
        } else {
            (cookie_b.clone(), uid_a)
        };
        handles.push(tokio::spawn(async move {
            c.post(url)
                .header(header::COOKIE, ck)
                .header("Idempotency-Key", Uuid::new_v4().to_string())
                .json(&json!({ "to_user_id": to_uid, "amount": 1000 }))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        }));
    }

    for h in handles {
        assert_eq!(h.await.unwrap(), 200);
    }

    let total_sum: i64 =
        sqlx::query_scalar("SELECT COALESCE(SUM(amount), 0)::BIGINT FROM ledger_entries")
            .fetch_one(&env.db)
            .await
            .unwrap();
    let unbalanced_tx: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::BIGINT FROM (SELECT transaction_id FROM ledger_entries GROUP BY transaction_id HAVING SUM(amount) <> 0) t",
    )
    .fetch_one(&env.db)
    .await
    .unwrap();
    let bal_a: i64 = sqlx::query_scalar("SELECT cached_balance FROM accounts WHERE id = $1")
        .bind(acc_a)
        .fetch_one(&env.db)
        .await
        .unwrap();
    let bal_b: i64 = sqlx::query_scalar("SELECT cached_balance FROM accounts WHERE id = $1")
        .bind(acc_b)
        .fetch_one(&env.db)
        .await
        .unwrap();

    assert_eq!(total_sum, 0);
    assert_eq!(unbalanced_tx, 0);
    assert_eq!(bal_a, 100000);
    assert_eq!(bal_b, 100000);
}

/// Starts a fake payment gateway that waits for `release` (if given) and then answers `status`.
async fn spawn_fake_gateway(status: u16, release: Option<Arc<Notify>>) -> String {
    let app = axum::Router::new().route(
        "/charge",
        axum::routing::post(move || {
            let release = release.clone();
            async move {
                if let Some(release) = release {
                    release.notified().await;
                }
                // A 2xx must carry a charge body; non-2xx bodies are ignored by the API.
                (
                    axum::http::StatusCode::from_u16(status).unwrap(),
                    axum::Json(json!({
                        "payment_url": "https://fake-gateway.test/pay",
                        "gateway_ref": "FAKE-1"
                    })),
                )
            }
        }),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    format!("http://{addr}/charge")
}

async fn send_signed_webhook(client: &Client, base_url: &str, body: Value) -> u16 {
    let raw = serde_json::to_vec(&body).unwrap();
    let sig = sign_hmac_sha256(TEST_HMAC_SECRET.as_bytes(), &raw);
    client
        .post(format!("{base_url}/api/webhooks/payment"))
        .header(header::CONTENT_TYPE, "application/json")
        .header("X-Signature", sig)
        .body(raw)
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

#[tokio::test]
async fn webhook_failed_during_checkout_does_not_double_restore_stock() {
    let _guard = TEST_LOCK.lock().await;
    // Gateway holds the charge request open, then rejects it with a definite 4xx.
    let release = Arc::new(Notify::new());
    let gateway_url = spawn_fake_gateway(400, Some(release.clone())).await;
    let env = setup_with_gateway(Some(gateway_url)).await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Headset', 1000, 5)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid, _aid, cookie) = register_and_login(
        &client,
        &env.base_url,
        "double@test.local",
        "StrongPass123!",
    )
    .await;

    let checkout = {
        let c = client.clone();
        let url = format!("{}/api/checkout", env.base_url);
        tokio::spawn(async move {
            c.post(url)
                .header(header::COOKIE, cookie)
                .header("Idempotency-Key", Uuid::new_v4().to_string())
                .json(&json!({
                    "items": [{ "product_id": 1, "qty": 2 }],
                    "expected_total": 2000
                }))
                .send()
                .await
                .unwrap()
                .status()
                .as_u16()
        })
    };

    // Wait until Tx #1 committed the order (stock reserved, still CREATING_PAYMENT).
    let mut order_id = None;
    for _ in 0..100 {
        order_id = sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM orders WHERE status = 'CREATING_PAYMENT'",
        )
        .fetch_optional(&env.db)
        .await
        .unwrap();
        if order_id.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let order_id = order_id.expect("checkout should create a CREATING_PAYMENT order");

    // The gateway's FAILED webhook arrives before the checkout request sees the 4xx.
    let wh = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "order_id": order_id, "event": "FAILED", "amount": 2000 }),
    )
    .await;
    assert_eq!(wh, 200);

    release.notify_one();
    assert_eq!(checkout.await.unwrap(), 400);

    let stock: i32 = sqlx::query_scalar("SELECT stock FROM products WHERE id = 1")
        .fetch_one(&env.db)
        .await
        .unwrap();
    assert_eq!(stock, 5, "stock must be restored exactly once");

    let order_status: String = sqlx::query_scalar("SELECT status FROM orders WHERE id = $1")
        .bind(order_id)
        .fetch_one(&env.db)
        .await
        .unwrap();
    assert_eq!(order_status, "FAILED");

    let idem_status: String =
        sqlx::query_scalar("SELECT status FROM idempotency_keys WHERE order_id = $1")
            .bind(order_id)
            .fetch_one(&env.db)
            .await
            .unwrap();
    assert_eq!(idem_status, "FAILED");
}

#[tokio::test]
async fn webhook_paid_resolves_idempotency_key_after_ambiguous_checkout() {
    let _guard = TEST_LOCK.lock().await;
    // 503 is ambiguous: the order stays CREATING_PAYMENT and the key stays PROCESSING.
    let gateway_url = spawn_fake_gateway(503, None).await;
    let env = setup_with_gateway(Some(gateway_url)).await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Webcam', 75000, 3)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid, _aid, cookie) =
        register_and_login(&client, &env.base_url, "ambig@test.local", "StrongPass123!").await;

    let key = Uuid::new_v4().to_string();
    let payload = json!({
        "items": [{ "product_id": 1, "qty": 1 }],
        "expected_total": 75000
    });
    let send_checkout = || {
        client
            .post(format!("{}/api/checkout", env.base_url))
            .header(header::COOKIE, &cookie)
            .header("Idempotency-Key", &key)
            .json(&payload)
            .send()
    };

    assert_eq!(send_checkout().await.unwrap().status().as_u16(), 503);

    let order_id: Uuid =
        sqlx::query_scalar("SELECT id FROM orders WHERE status = 'CREATING_PAYMENT'")
            .fetch_one(&env.db)
            .await
            .unwrap();

    // Before the webhook, a retry is correctly told the checkout is still processing.
    assert_eq!(send_checkout().await.unwrap().status().as_u16(), 409);

    let wh = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "order_id": order_id, "event": "PAID", "amount": 75000 }),
    )
    .await;
    assert_eq!(wh, 200);

    let idem_status: String =
        sqlx::query_scalar("SELECT status FROM idempotency_keys WHERE order_id = $1")
            .bind(order_id)
            .fetch_one(&env.db)
            .await
            .unwrap();
    assert_eq!(idem_status, "COMPLETED");

    // The same key now replays the paid order instead of returning 409 for 24 hours.
    let replay = send_checkout().await.unwrap();
    assert_eq!(replay.status().as_u16(), 200);
    let body: Value = replay.json().await.unwrap();
    assert_eq!(body["data"]["id"], json!(order_id));
    assert_eq!(body["data"]["status"], "PAID");
}

#[tokio::test]
async fn refresh_token_rotation_and_reuse_revokes_family() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    let (_uid, _aid, initial_cookie) = register_and_login(
        &client,
        &env.base_url,
        "rotate@test.local",
        "StrongPass123!",
    )
    .await;

    let refresh1 = client
        .post(format!("{}/api/auth/refresh", env.base_url))
        .header(header::COOKIE, &initial_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(refresh1.status().as_u16(), 200);

    let rotated_cookie = refresh1
        .headers()
        .get_all(header::SET_COOKIE)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .filter_map(|s| s.split(';').next())
        .collect::<Vec<_>>()
        .join("; ");

    // Replaying the old refresh token must fail and revoke the whole session family.
    let reuse = client
        .post(format!("{}/api/auth/refresh", env.base_url))
        .header(header::COOKIE, &initial_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(reuse.status().as_u16(), 401);

    let after_revoke = client
        .post(format!("{}/api/auth/refresh", env.base_url))
        .header(header::COOKIE, &rotated_cookie)
        .send()
        .await
        .unwrap();
    assert_eq!(after_revoke.status().as_u16(), 401);
}

#[tokio::test]
async fn login_rate_limit_blocks_sixth_attempt() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    let reg = client
        .post(format!("{}/api/auth/register", env.base_url))
        .json(&json!({ "email": "rl@test.local", "password": "StrongPass123!" }))
        .send()
        .await
        .unwrap();
    assert_eq!(reg.status().as_u16(), 201);

    for _ in 0..5 {
        let res = client
            .post(format!("{}/api/auth/login", env.base_url))
            .json(&json!({ "email": "rl@test.local", "password": "WrongPassword123!" }))
            .send()
            .await
            .unwrap();
        assert_eq!(res.status().as_u16(), 401);
    }

    let sixth = client
        .post(format!("{}/api/auth/login", env.base_url))
        .json(&json!({ "email": "rl@test.local", "password": "WrongPassword123!" }))
        .send()
        .await
        .unwrap();
    assert_eq!(sixth.status().as_u16(), 429);
}

#[tokio::test]
async fn cancel_order_enforces_if_match_and_restores_stock() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Stand', 100000, 5)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid, _aid, cookie) = register_and_login(
        &client,
        &env.base_url,
        "cancel@test.local",
        "StrongPass123!",
    )
    .await;

    let co: Value = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie)
        .header("Idempotency-Key", Uuid::new_v4().to_string())
        .json(&json!({
            "items": [{ "product_id": 1, "qty": 2 }],
            "expected_total": 200000
        }))
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let order_id = co["data"]["id"].as_str().unwrap();

    let stale = client
        .post(format!("{}/api/orders/{order_id}/cancel", env.base_url))
        .header(header::COOKIE, &cookie)
        .header(header::IF_MATCH, "99")
        .send()
        .await
        .unwrap();
    assert_eq!(stale.status().as_u16(), 412);

    let ok = client
        .post(format!("{}/api/orders/{order_id}/cancel", env.base_url))
        .header(header::COOKIE, &cookie)
        .header(header::IF_MATCH, "\"2\"")
        .send()
        .await
        .unwrap();
    assert_eq!(ok.status().as_u16(), 200);
    let ok_json: Value = ok.json().await.unwrap();
    assert_eq!(ok_json["data"]["status"], "CANCELLED");
    assert_eq!(ok_json["data"]["version"], 3);

    let again = client
        .post(format!("{}/api/orders/{order_id}/cancel", env.base_url))
        .header(header::COOKIE, &cookie)
        .header(header::IF_MATCH, "3")
        .send()
        .await
        .unwrap();
    assert_eq!(again.status().as_u16(), 409);

    let final_stock: i32 = sqlx::query_scalar("SELECT stock FROM products WHERE id = 1")
        .fetch_one(&env.db)
        .await
        .unwrap();
    assert_eq!(final_stock, 5);
}

#[tokio::test]
async fn reconcile_stale_orders_resolves_paid_and_missing_orders() {
    let _guard = TEST_LOCK.lock().await;

    let paid_order_id = Uuid::new_v4();
    let missing_order_id = Uuid::new_v4();

    let status_app = axum::Router::new().route(
        "/status/{order_id}",
        axum::routing::get({
            move |axum::extract::Path(id): axum::extract::Path<Uuid>| async move {
                if id == paid_order_id {
                    (
                        axum::http::StatusCode::OK,
                        axum::Json(json!({ "order_id": id, "status": "PAID" })),
                    )
                } else {
                    (
                        axum::http::StatusCode::NOT_FOUND,
                        axum::Json(json!({ "order_id": id, "status": "NOT_FOUND" })),
                    )
                }
            }
        }),
    );
    let status_listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let status_addr = status_listener.local_addr().unwrap();
    let status_server = tokio::spawn(async move {
        let _ = axum::serve(status_listener, status_app).await;
    });

    let env = setup_with_gateway_urls(None, Some(format!("http://{status_addr}/status"))).await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('SSD', 500000, 3)")
        .execute(&env.db)
        .await
        .unwrap();

    let (user_id, _aid, _cookie) = register_and_login(
        &client,
        &env.base_url,
        "reconcile@test.local",
        "StrongPass123!",
    )
    .await;

    sqlx::query(
        "INSERT INTO orders (id, user_id, total_amount, status, created_at) VALUES ($1, $2, 500000, 'CREATING_PAYMENT', NOW() - INTERVAL '20 minutes'), ($3, $2, 500000, 'CREATING_PAYMENT', NOW() - INTERVAL '20 minutes')",
    )
    .bind(paid_order_id)
    .bind(user_id)
    .bind(missing_order_id)
    .execute(&env.db)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO order_items (order_id, product_id, qty, unit_price) VALUES ($1, 1, 1, 500000), ($2, 1, 1, 500000)",
    )
    .bind(paid_order_id)
    .bind(missing_order_id)
    .execute(&env.db)
    .await
    .unwrap();

    sqlx::query(
        "INSERT INTO idempotency_keys (key, user_id, payload_hash, status, order_id) VALUES ('k-paid', $1, 'h1', 'PROCESSING', $2), ('k-miss', $1, 'h2', 'PROCESSING', $3)",
    )
    .bind(user_id)
    .bind(paid_order_id)
    .bind(missing_order_id)
    .execute(&env.db)
    .await
    .unwrap();

    let count = reconcile_stale_orders(&env.state).await.unwrap();
    assert_eq!(count, 2);

    let paid_status: String = sqlx::query_scalar("SELECT status FROM orders WHERE id = $1")
        .bind(paid_order_id)
        .fetch_one(&env.db)
        .await
        .unwrap();
    let missing_status: String = sqlx::query_scalar("SELECT status FROM orders WHERE id = $1")
        .bind(missing_order_id)
        .fetch_one(&env.db)
        .await
        .unwrap();
    assert_eq!(paid_status, "PAID");
    assert_eq!(missing_status, "FAILED");

    let stock_after: i32 = sqlx::query_scalar("SELECT stock FROM products WHERE id = 1")
        .fetch_one(&env.db)
        .await
        .unwrap();
    assert_eq!(stock_after, 4);

    let k_paid: String =
        sqlx::query_scalar("SELECT status FROM idempotency_keys WHERE key = 'k-paid'")
            .fetch_one(&env.db)
            .await
            .unwrap();
    let k_miss: String =
        sqlx::query_scalar("SELECT status FROM idempotency_keys WHERE key = 'k-miss'")
            .fetch_one(&env.db)
            .await
            .unwrap();
    assert_eq!(k_paid, "COMPLETED");
    assert_eq!(k_miss, "FAILED");

    let outbox_count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*)::BIGINT FROM outbox_events WHERE event_type = 'SEND_RECEIPT'",
    )
    .fetch_one(&env.db)
    .await
    .unwrap();
    assert_eq!(outbox_count, 1);

    status_server.abort();
}

#[tokio::test]
async fn register_ip_rate_limit_ignores_spoofed_forwarded_for() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    // The register limit is 10 per minute per IP. Rotating X-Forwarded-For must not help,
    // because the test client is not a trusted proxy.
    let mut statuses = Vec::new();
    for i in 0..11 {
        let status = client
            .post(format!("{}/api/auth/register", env.base_url))
            .header("X-Forwarded-For", format!("198.51.100.{i}"))
            .json(&json!({
                "email": format!("spoof{i}@test.local"),
                "password": "StrongPass123!"
            }))
            .send()
            .await
            .unwrap()
            .status()
            .as_u16();
        statuses.push(status);
    }

    assert!(
        statuses[..10].iter().all(|&s| s == 201),
        "statuses: {statuses:?}"
    );
    assert_eq!(statuses[10], 429, "statuses: {statuses:?}");
}

#[tokio::test]
async fn drain_outbox_processes_backlog_larger_than_one_batch() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;

    let backlog = OUTBOX_BATCH_SIZE * 2 + 7;
    sqlx::query(
        r#"
            INSERT INTO outbox_events (event_type, payload, queue_tier, status)
            SELECT 'SEND_RECEIPT', jsonb_build_object('n', g), 'bulk', 'PENDING'
            FROM generate_series(1, $1) AS g
        "#,
    )
    .bind(backlog)
    .execute(&env.db)
    .await
    .unwrap();

    let processed = drain_outbox(&env.state).await.unwrap();
    assert_eq!(processed as i64, backlog);

    let pending: i64 =
        sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM outbox_events WHERE status = 'PENDING'")
            .fetch_one(&env.db)
            .await
            .unwrap();
    assert_eq!(pending, 0);
}

async fn create_topup(
    client: &Client,
    base_url: &str,
    cookie: &str,
    key: Uuid,
    amount: i64,
) -> (u16, Value) {
    let res = client
        .post(format!("{base_url}/api/wallet/topups"))
        .header(header::COOKIE, cookie)
        .header("Idempotency-Key", key.to_string())
        .json(&json!({ "amount": amount }))
        .send()
        .await
        .unwrap();
    let status = res.status().as_u16();
    (status, res.json().await.unwrap())
}

async fn wallet_balance(client: &Client, base_url: &str, cookie: &str) -> i64 {
    let body: Value = client
        .get(format!("{base_url}/api/wallet"))
        .header(header::COOKIE, cookie)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    body["data"]["balance"].as_i64().unwrap()
}

#[tokio::test]
async fn topup_paid_webhook_credits_wallet_once_with_balanced_ledger() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    let (_, _, cookie_a) =
        register_and_login(&client, &env.base_url, "topa@test.local", "StrongPass123!").await;
    let (uid_b, _, cookie_b) =
        register_and_login(&client, &env.base_url, "topb@test.local", "StrongPass123!").await;

    let key = Uuid::new_v4();
    let (status, body) = create_topup(&client, &env.base_url, &cookie_a, key, 150_000).await;
    assert_eq!(status, 201, "{body}");
    assert_eq!(body["data"]["status"], "PENDING");
    assert!(body["data"]["payment_url"]
        .as_str()
        .unwrap()
        .contains("/pay/"));
    let topup_id = body["data"]["id"].as_str().unwrap().to_string();

    // Same Idempotency-Key replays the same top-up instead of creating a second one.
    let (status, replay) = create_topup(&client, &env.base_url, &cookie_a, key, 150_000).await;
    assert_eq!(status, 201);
    assert_eq!(replay["data"]["id"], topup_id.as_str());

    // Another user cannot see it.
    let other = client
        .get(format!("{}/api/wallet/topups/{topup_id}", env.base_url))
        .header(header::COOKIE, &cookie_b)
        .send()
        .await
        .unwrap()
        .status()
        .as_u16();
    assert_eq!(other, 404);

    // The gateway retries the PAID webhook concurrently; the wallet is credited exactly once.
    let mut handles = Vec::new();
    for _ in 0..5 {
        let c = client.clone();
        let base = env.base_url.clone();
        let id = topup_id.clone();
        handles.push(tokio::spawn(async move {
            send_signed_webhook(
                &c,
                &base,
                json!({ "reference_id": id, "event": "PAID", "amount": 150_000 }),
            )
            .await
        }));
    }
    for h in handles {
        assert_eq!(h.await.unwrap(), 200);
    }

    assert_eq!(
        wallet_balance(&client, &env.base_url, &cookie_a).await,
        150_000
    );

    let topup: Value = client
        .get(format!("{}/api/wallet/topups/{topup_id}", env.base_url))
        .header(header::COOKIE, &cookie_a)
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(topup["data"]["status"], "SUCCEEDED");

    let (entries, ledger_sum, clearing_balance): (i64, i64, i64) = sqlx::query_as(
        r#"
            SELECT
                (SELECT COUNT(*) FROM ledger_entries WHERE reference_id = $1)::BIGINT,
                (SELECT COALESCE(SUM(amount), 0) FROM ledger_entries)::BIGINT,
                (SELECT cached_balance FROM accounts
                 WHERE user_id IS NULL AND account_type = 'SYSTEM_CLEARING')
        "#,
    )
    .bind(&topup_id)
    .fetch_one(&env.db)
    .await
    .unwrap();
    assert_eq!(entries, 2, "one TOPUP_OUT + one TOPUP_IN");
    assert_eq!(ledger_sum, 0);
    assert_eq!(clearing_balance, -150_000);

    // The funded wallet can now actually be used.
    let transfer = client
        .post(format!("{}/api/wallet/transfer", env.base_url))
        .header(header::COOKIE, &cookie_a)
        .header("Idempotency-Key", Uuid::new_v4().to_string())
        .json(&json!({ "to_user_id": uid_b, "amount": 50_000 }))
        .send()
        .await
        .unwrap()
        .status()
        .as_u16();
    assert_eq!(transfer, 200);
    assert_eq!(
        wallet_balance(&client, &env.base_url, &cookie_a).await,
        100_000
    );
    assert_eq!(
        wallet_balance(&client, &env.base_url, &cookie_b).await,
        50_000
    );
}

#[tokio::test]
async fn topup_webhook_rejects_wrong_amount_and_paid_after_expiry() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    let (_, _, cookie) =
        register_and_login(&client, &env.base_url, "topx@test.local", "StrongPass123!").await;
    let (status, body) =
        create_topup(&client, &env.base_url, &cookie, Uuid::new_v4(), 75_000).await;
    assert_eq!(status, 201, "{body}");
    let topup_id = body["data"]["id"].as_str().unwrap().to_string();

    let wrong_amount = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "reference_id": topup_id, "event": "PAID", "amount": 1 }),
    )
    .await;
    assert_eq!(wrong_amount, 400);

    let expired = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "reference_id": topup_id, "event": "EXPIRED", "amount": 75_000 }),
    )
    .await;
    assert_eq!(expired, 200);

    let late_paid = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "reference_id": topup_id, "event": "PAID", "amount": 75_000 }),
    )
    .await;
    assert_eq!(late_paid, 409);

    assert_eq!(wallet_balance(&client, &env.base_url, &cookie).await, 0);
    let ledger_rows: i64 = sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM ledger_entries")
        .fetch_one(&env.db)
        .await
        .unwrap();
    assert_eq!(ledger_rows, 0);
}

#[tokio::test]
async fn topup_rejected_by_gateway_is_marked_failed() {
    let _guard = TEST_LOCK.lock().await;
    let gateway_url = spawn_fake_gateway(400, None).await;
    let env = setup_with_gateway(Some(gateway_url)).await;
    let client = Client::new();

    let (uid, _, cookie) =
        register_and_login(&client, &env.base_url, "topf@test.local", "StrongPass123!").await;
    let (status, _) = create_topup(&client, &env.base_url, &cookie, Uuid::new_v4(), 20_000).await;
    assert_eq!(status, 400);

    let topup_status: String =
        sqlx::query_scalar("SELECT status FROM wallet_topups WHERE user_id = $1")
            .bind(uid)
            .fetch_one(&env.db)
            .await
            .unwrap();
    assert_eq!(topup_status, "FAILED");
}

async fn delete_account(client: &Client, base_url: &str, cookie: &str) -> u16 {
    client
        .delete(format!("{base_url}/api/users/me"))
        .header(header::COOKIE, cookie)
        .send()
        .await
        .unwrap()
        .status()
        .as_u16()
}

#[tokio::test]
async fn delete_account_is_blocked_while_topup_or_order_is_unpaid() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    let product_id: i32 = sqlx::query_scalar(
        "INSERT INTO products (name, price_idr, stock) VALUES ('Mouse', 25000, 3) RETURNING id",
    )
    .fetch_one(&env.db)
    .await
    .unwrap();

    let (_, _, cookie) =
        register_and_login(&client, &env.base_url, "del@test.local", "StrongPass123!").await;

    let (status, topup) =
        create_topup(&client, &env.base_url, &cookie, Uuid::new_v4(), 30_000).await;
    assert_eq!(status, 201, "{topup}");
    let topup_id = topup["data"]["id"].as_str().unwrap().to_string();

    let checkout: Value = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie)
        .header("Idempotency-Key", Uuid::new_v4().to_string())
        .json(
            &json!({ "items": [{ "product_id": product_id, "qty": 1 }], "expected_total": 25000 }),
        )
        .send()
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let order_id = checkout["data"]["id"].as_str().unwrap().to_string();

    assert_eq!(delete_account(&client, &env.base_url, &cookie).await, 409);

    let expire_topup = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "reference_id": topup_id, "event": "EXPIRED", "amount": 30_000 }),
    )
    .await;
    assert_eq!(expire_topup, 200);
    // The unpaid order still blocks deletion.
    assert_eq!(delete_account(&client, &env.base_url, &cookie).await, 409);

    let expire_order = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "reference_id": order_id, "event": "EXPIRED", "amount": 25_000 }),
    )
    .await;
    assert_eq!(expire_order, 200);
    assert_eq!(delete_account(&client, &env.base_url, &cookie).await, 200);
}

#[tokio::test]
async fn topup_started_during_account_deletion_waits_and_is_rejected() {
    let _guard = TEST_LOCK.lock().await;
    let env = setup().await;
    let client = Client::new();

    let (uid, _, cookie) =
        register_and_login(&client, &env.base_url, "race@test.local", "StrongPass123!").await;

    // Simulate an in-flight account deletion: user row locked and soft-deleted, not committed.
    let mut deletion = env.db.begin().await.unwrap();
    sqlx::query("SELECT id FROM users WHERE id = $1 FOR UPDATE")
        .bind(uid)
        .execute(&mut *deletion)
        .await
        .unwrap();
    sqlx::query("UPDATE users SET deleted_at = NOW() WHERE id = $1")
        .bind(uid)
        .execute(&mut *deletion)
        .await
        .unwrap();

    let topup = {
        let c = client.clone();
        let base = env.base_url.clone();
        let ck = cookie.clone();
        tokio::spawn(async move { create_topup(&c, &base, &ck, Uuid::new_v4(), 50_000).await.0 })
    };

    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(
        !topup.is_finished(),
        "top-up must wait for the deletion to finish"
    );

    deletion.commit().await.unwrap();
    assert_eq!(topup.await.unwrap(), 404);

    let rows: i64 =
        sqlx::query_scalar("SELECT COUNT(*)::BIGINT FROM wallet_topups WHERE user_id = $1")
            .bind(uid)
            .fetch_one(&env.db)
            .await
            .unwrap();
    assert_eq!(rows, 0, "no PENDING top-up may exist for a deleted user");
}

#[tokio::test]
async fn webhook_paid_before_gateway_response_keeps_order_paid() {
    let _guard = TEST_LOCK.lock().await;
    // The user pays so fast that the PAID webhook lands before the charge response returns.
    let release = Arc::new(Notify::new());
    let gateway_url = spawn_fake_gateway(200, Some(release.clone())).await;
    let env = setup_with_gateway(Some(gateway_url)).await;
    let client = Client::new();

    sqlx::query("INSERT INTO products (name, price_idr, stock) VALUES ('Keyboard', 1000, 5)")
        .execute(&env.db)
        .await
        .unwrap();

    let (_uid, _aid, cookie) =
        register_and_login(&client, &env.base_url, "fast@test.local", "StrongPass123!").await;

    let idem_key = Uuid::new_v4();
    let checkout_body = json!({
        "items": [{ "product_id": 1, "qty": 2 }],
        "expected_total": 2000
    });
    let checkout = {
        let c = client.clone();
        let url = format!("{}/api/checkout", env.base_url);
        let ck = cookie.clone();
        let body = checkout_body.clone();
        tokio::spawn(async move {
            let res = c
                .post(url)
                .header(header::COOKIE, ck)
                .header("Idempotency-Key", idem_key.to_string())
                .json(&body)
                .send()
                .await
                .unwrap();
            let status = res.status().as_u16();
            (status, res.json::<Value>().await.unwrap())
        })
    };

    // Wait until Tx #1 committed the order and the API is blocked on the gateway.
    let mut order_id = None;
    for _ in 0..100 {
        order_id = sqlx::query_scalar::<_, Uuid>(
            "SELECT id FROM orders WHERE status = 'CREATING_PAYMENT'",
        )
        .fetch_optional(&env.db)
        .await
        .unwrap();
        if order_id.is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let order_id = order_id.expect("checkout should create a CREATING_PAYMENT order");

    let wh = send_signed_webhook(
        &client,
        &env.base_url,
        json!({ "reference_id": order_id, "event": "PAID", "amount": 2000 }),
    )
    .await;
    assert_eq!(wh, 200, "CREATING_PAYMENT -> PAID must be allowed");

    // Now the gateway answers 200 with a payment link.
    release.notify_one();
    let (status, body) = checkout.await.unwrap();
    assert_eq!(status, 201, "{body}");
    assert_eq!(
        body["data"]["status"], "PAID",
        "response must report the real status"
    );

    let (order_status, receipts, stock): (String, i64, i32) = sqlx::query_as(
        r#"
            SELECT
                (SELECT status FROM orders WHERE id = $1),
                (SELECT COUNT(*) FROM outbox_events WHERE event_type = 'SEND_RECEIPT')::BIGINT,
                (SELECT stock FROM products WHERE id = 1)
        "#,
    )
    .bind(order_id)
    .fetch_one(&env.db)
    .await
    .unwrap();
    assert_eq!(
        order_status, "PAID",
        "a late gateway response must not move PAID back"
    );
    assert_eq!(receipts, 1);
    assert_eq!(stock, 3, "stock stays reserved for the paid order");

    // Retrying with the same Idempotency-Key replays the PAID result.
    let replay = client
        .post(format!("{}/api/checkout", env.base_url))
        .header(header::COOKIE, &cookie)
        .header("Idempotency-Key", idem_key.to_string())
        .json(&checkout_body)
        .send()
        .await
        .unwrap();
    assert_eq!(replay.status().as_u16(), 201);
    let replay: Value = replay.json().await.unwrap();
    assert_eq!(replay["data"]["id"], order_id.to_string());
    assert_eq!(replay["data"]["status"], "PAID");
}
