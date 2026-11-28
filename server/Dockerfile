# Build the neeko binary, then ship it on a slim base. Step 5 hardens this
# (non-root, distroless/scratch, healthcheck, multi-arch).
FROM rust:1-bookworm AS build
WORKDIR /src
COPY . .
RUN cargo build --release -p neeko

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends ca-certificates && rm -rf /var/lib/apt/lists/*
COPY --from=build /src/target/release/neeko /usr/local/bin/neeko
EXPOSE 8080
ENTRYPOINT ["neeko"]
CMD ["serve"]
