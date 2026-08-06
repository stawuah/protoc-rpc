FROM rust:1.95-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM debian:bookworm-slim
RUN useradd --system --uid 10001 protoc-rpc
COPY --from=build /src/target/release/protoc-rpc /usr/local/bin/protoc-rpc
USER 10001
EXPOSE 8899 10000 9090
ENTRYPOINT ["/usr/local/bin/protoc-rpc"]
