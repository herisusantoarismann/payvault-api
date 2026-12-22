# syntax=docker/dockerfile:1

FROM rust:1-bookworm AS builder
WORKDIR /app

COPY Cargo.toml Cargo.lock ./
RUN mkdir -p src/bin \
    && echo "pub fn _stub() {}" > src/lib.rs \
    && echo "fn main() {}" > src/bin/api.rs \
    && echo "fn main() {}" > src/bin/worker.rs \
    && cargo build --release --bins \
    && rm -rf src

COPY src ./src
COPY migrations ./migrations
COPY .sqlx ./.sqlx
ENV SQLX_OFFLINE=true
RUN touch src/lib.rs src/bin/api.rs src/bin/worker.rs \
    && cargo build --release --bins

FROM debian:bookworm-slim AS runtime
RUN apt-get update \
    && apt-get install -y --no-install-recommends ca-certificates \
    && rm -rf /var/lib/apt/lists/* \
    && useradd --system --create-home --shell /usr/sbin/nologin payvault

WORKDIR /app
COPY --from=builder /app/target/release/api /usr/local/bin/api
COPY --from=builder /app/target/release/worker /usr/local/bin/worker
COPY migrations ./migrations

USER payvault
ENV APP_HOST=0.0.0.0
ENV APP_PORT=8080
ENV ENABLE_MOCK_GATEWAY=false

EXPOSE 8080
CMD ["api"]
