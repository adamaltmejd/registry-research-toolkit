# syntax=docker/dockerfile:1.29.0@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

# reg_webapp deployment image for the global catalog: the Rust server (`reg-meta serve`)
# alone, with the baked catalog (crates/DESIGN.md, "Distribution"). It serves the API
# and `/mcp`. A steward's image is steward.Dockerfile.
#
# Build context is the REPO ROOT (not reg_webapp/): the server stage needs the
# Cargo workspace. The catalog comes in as the named build context `catalog`, a
# directory holding the release's `reg_meta.db.zst`, with its SHA-256 as a build arg
# (container-build.yml supplies both: a release's asset, or for a release not yet
# published, its run's artifact). Build with:
#
#   gh release download vX.Y.Z --pattern reg_meta.db.zst --dir /tmp/catalog
#   docker build -f reg_webapp/Dockerfile -t reg-webapp \
#     --build-context catalog=/tmp/catalog --build-arg REG_META_DB_SHA256=<hex> .
#
# (`gh release view vX.Y.Z --json assets` lists each asset's digest.)
#
# Three stages: (1) a DB-bake stage verifies the catalog DB and unpacks it with zstd —
# isolated so server edits don't re-bake it (#290), (2) a pinned Rust stage builds
# `reg-meta`, (3) a lean runtime that runs `reg-meta serve` behind an entrypoint smoke
# gate.
#
# Every external image — the syntax frontend and each FROM base — is pinned as
# a readable exact tag PLUS its immutable multi-arch
# manifest digest, so a rebuild resolves byte-identical content even after the
# tag is republished. Bump both halves together, and resolve the digest from
# the exact tag you name; a tag alone is mutable and would make image content
# non-reproducible.

# ---------------------------------------------------------------------------
# Stage 1 — regmeta-db: verify + bake the reg_meta DB.
# ---------------------------------------------------------------------------
# Isolated from the server stage (#290): it copies only from the `catalog` context, so
# its cache key is the base image, that file and the digest ARG, and server edits reuse
# the cached DB layer instead of re-baking it.
#
# The stage checks `reg_meta.db.zst` against REG_META_DB_SHA256 and unpacks it into
# /opt/reg_meta, which the runtime serves with `reg-meta serve --db`. A missing file
# fails the build at its COPY (#343). Schema admission is the server's, at boot (the
# entrypoint smoke gate); container-build.yml's schema guard keeps a mismatched schema
# from being built at all.
#
# The digest has no default: an unverified catalog never enters the image. It is bare
# lowercase hex (GitHub's `sha256:` prefix stripped).
FROM debian:trixie-20261104-slim@sha256:a72b4433de1cf7d6bae0c4cee74d0547f58601a643b3375f070c51600d63b6b2 AS regmeta-db

RUN apt-get update \
    && apt-get install -y --no-install-recommends zstd \
    && rm -rf /var/lib/apt/lists/*

ARG REG_META_DB_SHA256
WORKDIR /opt/reg_meta
COPY --from=catalog reg_meta.db.zst db.zst
RUN : "${REG_META_DB_SHA256:?build arg REG_META_DB_SHA256 is required}" \
    && printf '%s  db.zst\n' "$REG_META_DB_SHA256" | sha256sum --strict -c - \
    && zstd -q -d --rm db.zst -o reg_meta.db \
    && mkdir -p /opt/reg_webapp \
    && sha256sum reg_meta.db | cut -d' ' -f1 > /opt/reg_webapp/catalog.sha256

# The last step hashes the unpacked catalog, which came from the verified asset. The
# entrypoint, shared with steward.Dockerfile, reads it and passes it to the server as
# REG_META_CATALOG_SHA256, which only a steward's pair admission uses. It lives outside
# /opt/reg_meta, the served --db directory.

# Read-only confinement of the baked WAL-mode DB relies on the server opening it
# `immutable=1` (#283) — no WAL checkpoint / sidecar cleanup needed here.

# ---------------------------------------------------------------------------
# Stage 2 — server: build the `reg-meta` binary.
# ---------------------------------------------------------------------------
# Same Debian release as the runtime base, so the binary's glibc matches. The
# workspace manifest names every crate under crates/ as a member, so all of them
# are copied; only `reg-meta` and its dependencies are built. `--locked` asserts
# Cargo.lock is current (CI parity).
FROM rust:1.100.1-slim-trixie@sha256:391b75c3f92c9be38199a8c5b93a4e05394f1b33e288aac99f327706f918a578 AS server
WORKDIR /build
COPY Cargo.toml Cargo.lock ./
COPY crates/ ./crates/
RUN cargo build --release --locked -p reg-meta

# ---------------------------------------------------------------------------
# Stage 3 — runtime: `reg-meta serve` behind the entrypoint smoke gate.
# ---------------------------------------------------------------------------
# Debian slim plus curl, which the entrypoint's smoke gate probes with.
FROM debian:trixie-20261104-slim@sha256:a72b4433de1cf7d6bae0c4cee74d0547f58601a643b3375f070c51600d63b6b2 AS runtime

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl \
    && rm -rf /var/lib/apt/lists/*

# Non-root runtime user (the server needs no write access to anything it ships).
RUN groupadd --system app && useradd --system --gid app --home /app app

COPY --from=server /build/target/release/reg-meta /usr/local/bin/reg-meta
COPY --from=regmeta-db /opt/reg_meta /opt/reg_meta
COPY --from=regmeta-db /opt/reg_webapp/catalog.sha256 /opt/reg_webapp/catalog.sha256
# chmod explicitly: don't rely on the source file's executable bit surviving the
# CI checkout / build-context transfer.
COPY reg_webapp/docker-entrypoint.sh /usr/local/bin/docker-entrypoint.sh
RUN chmod +x /usr/local/bin/docker-entrypoint.sh

# The cache validators' content digest (crates/reg-meta/src/validator.rs): the served
# binary and databases, hashed here because hashing the DBs at boot on Fly's throttled
# rootfs (~8 MiB/s cold) would outlast the entrypoint's readiness deadline. The
# entrypoint passes it to the server as REG_META_CONTENT_DIGEST.
RUN mkdir -p /opt/reg_webapp \
    && { sha256sum /usr/local/bin/reg-meta; \
        printf '%s\n' /opt/reg_meta/*.db | LC_ALL=C sort | xargs sha256sum; } \
    | sha256sum | cut -d' ' -f1 > /opt/reg_webapp/content.sha256

# The entrypoint's catalog selection: the global catalog, no holdings partner.
ENV REG_META_CATALOG=global

USER app
EXPOSE 8000

# The entrypoint probes `context`, `search`, docs search and `/mcp` before handing the
# foreground to the server; a failed probe exits non-zero and the container never
# serves traffic (reg_webapp/DESIGN.md → Deployment).
ENTRYPOINT ["docker-entrypoint.sh"]
