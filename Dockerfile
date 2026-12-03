
FROM rust:1-bookworm AS builder

WORKDIR /app

COPY . .

RUN cargo build --locked --release -p receiver

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates curl \
    && rm -rf /var/lib/apt/lists/*

RUN useradd --system --uid 10001 observability

WORKDIR /app

COPY --from=builder \
    /app/target/release/receiver \
    /usr/local/bin/receiver

USER observability

EXPOSE 3000

CMD ["receiver"]
