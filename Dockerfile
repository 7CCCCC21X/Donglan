# 容器方式（可选）：Google Cloud 上推荐 deploy/gcp/rt.sh 直接装在虚拟机上（systemd），这里给本地测试或别的平台用。
# docker build -t ruletaker .
# 两个基础镜像按摘要固定（2026-12-23 在 Docker Hub 和 AWS 公共镜像上核对一致）：同一个标签以后换了内容也不会悄悄换进来；要跟上系统更新，
# 就查新摘要再改这里。
FROM rust:1.85-slim-bookworm@sha256:9f841bbe9e7d8e37ceb96ed907265a3a0df7f44e3737d0b100e7907a679acb36 AS build
RUN apt-get update && apt-get install -y --no-install-recommends build-essential pkg-config ca-certificates \
    && rm -rf /var/lib/apt/lists/*
WORKDIR /src
COPY Cargo.toml Cargo.lock rustfmt.toml ruletaker.env.example ./
COPY src ./src
COPY web ./web
COPY tests ./tests
# 依赖按 Cargo.lock 锁定的版本和哈希；离线测试有一个失败就构建失败
RUN cargo test --release --locked -q && cargo build --release --locked

FROM debian:bookworm-slim@sha256:8fc23199a66929a35c183c2592c022cd5a99f07fd512fc0e1b9cee4b7329fe2c
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/* \
    && useradd --system --uid 10001 --home-dir /data ruletaker && mkdir -p /data && chown ruletaker /data
COPY --from=build /src/target/release/ruletaker /usr/local/bin/ruletaker
ENV STATE_DB=/data/ruletaker.sqlite3
VOLUME ["/data"]
USER ruletaker
CMD ["ruletaker", "run"]
