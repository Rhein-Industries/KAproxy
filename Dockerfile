FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release --locked

FROM gcr.io/distroless/cc-debian12:nonroot
COPY --from=build /src/target/release/kaproxy /usr/local/bin/kaproxy
EXPOSE 8080
ENTRYPOINT ["/usr/local/bin/kaproxy", "serve", "-c", "/etc/kaproxy/kaproxy.yaml"]
