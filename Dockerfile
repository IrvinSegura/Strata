# syntax=docker/dockerfile:1
#
# Strata node and client in a small image:
#
#   docker build -t strata .
#   docker run -p 7379:7379 -p 9100:9100 -v strata-data:/var/lib/strata strata
#
# Flags and STRATA_* variables configure it like the binary; see `strata --help`.

FROM rust:1-slim-bookworm AS build
WORKDIR /src
COPY . .
# The image's own stable toolchain builds it; the file would download another.
RUN rm -f rust-toolchain.toml \
    && cargo build --release --locked -p strata-server -p strata-cli \
    && cp target/release/strata target/release/strata-cli /usr/local/bin/

FROM debian:bookworm-slim
RUN useradd --system --home-dir /var/lib/strata --shell /usr/sbin/nologin strata \
    && mkdir -p /var/lib/strata /var/lib/strata-backups \
    && chown strata:strata /var/lib/strata /var/lib/strata-backups
COPY --from=build /usr/local/bin/strata /usr/local/bin/strata-cli /usr/local/bin/
COPY LICENSE-MIT LICENSE-APACHE /usr/share/doc/strata/
USER strata
VOLUME ["/var/lib/strata", "/var/lib/strata-backups"]
EXPOSE 7379 9100
ENV STRATA_DATA_DIR=/var/lib/strata \
    STRATA_LISTEN=0.0.0.0:7379 \
    STRATA_BACKUP_DIR=/var/lib/strata-backups \
    STRATA_METRICS_LISTEN=0.0.0.0:9100
ENTRYPOINT ["strata"]
