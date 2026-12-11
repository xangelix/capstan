# syntax=docker/dockerfile:1

# Full image (not -slim): aws-lc-sys (rustls backend) needs a C toolchain.
# Keep the Debian release in sync with the runtime image below (glibc).
FROM docker.io/library/rust:1-trixie AS build
WORKDIR /src
COPY Cargo.toml Cargo.lock ./
COPY src ./src
COPY examples ./examples
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked --bin capstan --example example-job \
 && mkdir -p /out/bin /out/scratch \
 && cp target/release/capstan target/release/examples/example-job /out/bin/

# glibc + libgcc + CA certs, no shell or package manager. Runs as uid 65532.
FROM gcr.io/distroless/cc-debian13:nonroot
COPY --from=build /out/bin/ /usr/local/bin/
# Distroless has no mkdir/chown: ship the scratch dir pre-owned by nonroot, so a
# fresh named volume mounted here inherits that ownership.
COPY --from=build --chown=65532:65532 /out/scratch /scratch
ENV LISTEN_ADDR=0.0.0.0:8080 \
    SCRATCH_DIR=/scratch \
    JOB_COMMAND=/usr/local/bin/example-job
EXPOSE 8080
# Healthcheck: `capstan healthcheck` (see compose.yml; OCI images carry none).
ENTRYPOINT ["/usr/local/bin/capstan"]
