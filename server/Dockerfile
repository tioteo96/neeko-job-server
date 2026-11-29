# syntax=docker/dockerfile:1
# neeko — one static binary on a distroless base. Built natively for the platform it
# is built on (CI builds amd64 and arm64 on runners of each kind and joins them).

FROM rust:1-alpine AS build
# musl + a C toolchain for the crates that compile C or assembly (ring).
RUN apk add --no-cache build-base
WORKDIR /src
COPY . .
# Queries are checked against the committed cache in .sqlx, not a live database.
ENV SQLX_OFFLINE=true
# On Alpine the default target is musl and the result is a fully static binary.
RUN --mount=type=cache,target=/usr/local/cargo/registry \
    --mount=type=cache,target=/src/target \
    cargo build --release --locked -p neeko \
    && cp target/release/neeko /neeko

# No shell, no package manager, CA certificates included, runs as uid 65532.
FROM gcr.io/distroless/static-debian12:nonroot
COPY --from=build /neeko /usr/local/bin/neeko
USER nonroot
EXPOSE 8080
# `neeko healthcheck` asks the local server's /healthz (there is no curl in here).
HEALTHCHECK --interval=10s --timeout=3s --start-period=15s --retries=3 \
    CMD ["/usr/local/bin/neeko", "healthcheck"]
ENTRYPOINT ["/usr/local/bin/neeko"]
# Apply pending migrations, then serve. Use `serve` alone if migrations are run as
# their own step (docs/DEPLOY.md), or any other subcommand: `tokens bootstrap`, …
CMD ["serve", "--migrate"]
