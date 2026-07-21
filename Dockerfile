FROM rust:1.88-alpine AS builder

RUN apk add --no-cache build-base cmake perl

WORKDIR /app
COPY Cargo.toml Cargo.lock ./
COPY src ./src
RUN cargo build --release --locked --bin scootgate

FROM alpine:3.22

RUN apk add --no-cache ca-certificates \
    && addgroup -S scootgate \
    && adduser -S -D -H -h /nonexistent -s /sbin/nologin -G scootgate scootgate \
    && mkdir -p /app/data \
    && chown scootgate:scootgate /app/data

COPY --from=builder /app/target/release/scootgate /usr/local/bin/scootgate

USER scootgate
WORKDIR /app

ENTRYPOINT ["/usr/local/bin/scootgate"]
CMD ["--config", "/etc/scootgate/scootgate.toml"]
