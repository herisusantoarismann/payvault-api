# PayVault API (Rust Learning & Portfolio Project)

Backend API latihan skala **Mid-Senior & Senior** menggunakan **Rust (`axum` + `sqlx` + `PostgreSQL 16` + `Redis 7`)**.

> Lihat panduan lengkap arsitektur, daftar tabel SQL, daftar lengkap endpoint per fase, dan daftar crates di **[`ROADMAP.md`](./ROADMAP.md)**.

---

## Persiapan Cepat (Tanpa Postman!)

### 1. Jalankan Postgres & Redis via Docker
```powershell
docker compose up -d
```
> **Catatan port:** Postgres dipetakan ke port host **`5433`** (bukan `5432`, karena port `5432` sudah dipakai di mesin lokal ini). Database dev (`payvault`) dan database test (`payvault_test`) otomatis terbuat saat container pertama kali menyala.

### 2. Siapkan `.env` & `cargo init`
```powershell
Copy-Item .env.example .env
cargo init --name payvault-api
```
Lalu lengkapi `dependencies` di `Cargo.toml` sesuai daftar di `ROADMAP.md`, dan install `sqlx-cli`:
```powershell
cargo install sqlx-cli --no-default-features --features postgres
```

---

## Cara Punya Dokumentasi API + Pengganti Postman Langsung di Browser

Pasang **`utoipa`** + **`utoipa-swagger-ui`** di router `axum` lo. Begitu server jalan di `http://127.0.0.1:8080/docs`, lo langsung punya halaman **Swagger UI** interaktif yang:
1. Selalu sinkron dengan kode Rust (`#[derive(ToSchema)]` & `#[utoipa::path(...)]`).
2. Bisa dipakai untuk **nembak & test semua API langsung dari browser** lewat tombol **"Try it out"**!

### Contoh Minimal Pasang Swagger UI di Axum (`utoipa`):
```rust
use axum::{routing::get, Json, Router};
use serde::Serialize;
use utoipa::{OpenApi, ToSchema};
use utoipa_swagger_ui::SwaggerUi;

#[derive(Serialize, ToSchema)]
struct HealthResponse {
    status: String,
}

#[utoipa::path(
    get,
    path = "/healthz",
    responses((status = 200, description = "Liveness OK", body = HealthResponse))
)]
async fn healthz() -> Json<HealthResponse> {
    Json(HealthResponse { status: "alive".into() })
}

#[derive(OpenApi)]
#[openapi(paths(healthz), components(schemas(HealthResponse)))]
struct ApiDoc;

pub fn app_router() -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .merge(SwaggerUi::new("/docs").url("/api-docs/openapi.json", ApiDoc::openapi()))
}
```

### Alternatif Pengganti Postman Lainnya di Repo Ini:
- **VS Code / Cursor REST Client:** Install extension `humao.rest-client`, buka file [`api.http`](./api.http), lalu klik **"Send Request"** langsung di editor.
- **PowerShell (`curl.exe`):**
  ```powershell
  curl.exe -i http://127.0.0.1:8080/healthz
  ```
