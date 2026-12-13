# ksmith Local Dev Environment

Local development stack for exercising `ksmith` without external VPS instances:
- `dev/docker-compose.dind.yml`: 3-node Docker-in-Docker Swarm (`swarm-manager`, `swarm-worker-1`, `swarm-worker-2`) with `./dev/workspace` mounted to `/workspace` in every node.
- `dev/docker-compose.rustfs.yml`: `rustfs/rustfs:latest` S3-compatible object store for OpenDAL backup/restore testing.
- `dev/examples/`: Standalone `producer` and `consumer` example binaries (`ksmith-dev-examples`).

All commands below assume you run them from the repository root (`./`).

## Install `ksmith` Locally

Build and install the `ksmith` CLI into your Cargo bin directory (`~/.cargo/bin/ksmith`):

```bash
./scripts/install.sh
```

Export `DOCKER_HOST` and `KSMITH_CONFIG_PATH` in your current shell so `docker` and `ksmith` target the DIND Swarm and dev config without repeating `--config`:

```bash
export DOCKER_HOST=tcp://localhost:2375
export KSMITH_CONFIG_PATH=./dev/workspace/ksmith.toml
```

## Shell Autocomplete

Generate shell completions with `ksmith autocomplete` (defaults to `$SHELL` when no shell argument is given; supported: `bash`, `zsh`, `fish`, `powershell`, `elvish`):

```bash
# Bash (current session)
source <(ksmith autocomplete bash)

# Bash (persistent)
ksmith autocomplete bash > ~/.local/share/bash-completion/completions/ksmith

# Zsh (ensure ~/.zsh/completions is in $fpath before compinit)
ksmith autocomplete zsh > ~/.zsh/completions/_ksmith

# Fish
ksmith autocomplete fish > ~/.config/fish/completions/ksmith.fish
```

## 1. Start DIND Swarm + rustfs

```bash
./scripts/compose-up.sh
```

This starts the 3 DIND nodes and `rustfs`, then runs `./scripts/swarm-init.sh` to initialize the Swarm and join both workers. Verify the swarm via the exposed manager socket:

```bash
DOCKER_HOST=tcp://localhost:2375 docker node ls
```

To re-run swarm initialization standalone:

```bash
./scripts/swarm-init.sh
```

To reset the Docker Swarm and clear all DIND volume data and generated files in `dev/workspace/`:

```bash
./scripts/swarm-reset.sh
```

## 2. Deploy Kafka onto the DIND Swarm with `ksmith init`

Write `ksmith.toml`, stack files, and certs into `dev/workspace/` (mounted at `/workspace` on all 3 Swarm nodes so you can inspect them directly in your IDE):

```bash
ksmith init \
  --stack-dir ./dev/workspace/ksmith-stack \
  --cert-dir ./dev/workspace/ksmith-certs \
  --cluster-name dev-cluster \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --external-addrs localhost:19092,localhost:19093,localhost:19094 \
  --advertise-addr 10.0.0.1 \
  --enable-auth \
  --admin-password devadminpass
```

Omitting `:role` defaults each node to `combined` (controller + broker), giving the 3-controller KRaft quorum required for multi-node clusters. `--external-addrs` adds a host-reachable `EXTERNAL` listener (`localhost:19092..19094`) so host-side Kafka clients can connect through the published DIND ports while brokers replicate internally over `10.0.0.1..3:9092`. If you want to inspect the generated `ksmith.toml` and stack files without deploying, pass `--dry-run`.

## 3. Configure rustfs (S3-Compatible Object Storage)

`rustfs` is already started by `./scripts/compose-up.sh`:

- S3 API endpoint: `http://localhost:9000`
- Web console: `http://localhost:9001`
- Access key: `rustfsrustfs`
- Secret key: `rustfsrustfs`

Create a bucket (for example `kafka-backups`) in the console or via an S3 client, then configure `[backup]` in `./dev/workspace/ksmith.toml` to point at `rustfs`:

```toml
[backup]
backend = "s3"
s3_endpoint = "http://localhost:9000"
s3_bucket = "kafka-backups"
s3_region = "us-east-1"
s3_access_key = "rustfsrustfs"
s3_secret_key = "rustfsrustfs"
```

Run backup and restore commands against the configured `rustfs` target (export `KSMITH_SASL_PASSWORD` from step 2 when `--enable-auth` was used):

```bash
export KSMITH_SASL_PASSWORD=devadminpass
ksmith topic list
ksmith backup create
ksmith backup list
ksmith backup restore
```

## 4. Run Example Producer and Consumer

Plaintext defaults (`BOOTSTRAP_SERVERS=localhost:9092`, `KAFKA_TOPIC=dev-events`):

```bash
BOOTSTRAP_SERVERS=localhost:19092 cargo run -p ksmith-dev-examples --example producer
BOOTSTRAP_SERVERS=localhost:19092 cargo run -p ksmith-dev-examples --example consumer
```

With SASL_SSL (`SCRAM-SHA-512`):

Set credentials in your shell:

```bash
export BOOTSTRAP_SERVERS=localhost:19092
export KAFKA_CA_CERT=./dev/workspace/ksmith-certs/ca.crt
export KAFKA_SASL_USERNAME=admin
export KAFKA_SASL_PASSWORD=devadminpass
```

```bash
cargo run -p ksmith-dev-examples --example producer -- --topic="dev-events" "hello over sasl_ssl"

cargo run -p ksmith-dev-examples --example consumer -- --topic="dev-events" --max-messages=1 --timeout-secs=10
```

Example CLI arguments (each also supports an env var fallback):
- `--topic` / `KAFKA_TOPIC` (default `dev-events`)
- `<message>` positional arg / `KAFKA_MESSAGE` (producer only; default `"hello from ksmith dev producer"`)
- `--max-messages` / `KAFKA_MAX_MESSAGES` (consumer only; default `1`)
- `--timeout-secs` / `KAFKA_TIMEOUT_SECS` (consumer only; default `10`)

Supported environment variables:
- `BOOTSTRAP_SERVERS` (default `localhost:9092`)
- `KAFKA_CA_CERT` (optional CA PEM file path)
- `KAFKA_SASL_USERNAME` (optional SCRAM-SHA-512 username)
- `KAFKA_SASL_PASSWORD` (optional SCRAM-SHA-512 password)

## 5. Tear Down

```bash
./scripts/compose-down.sh
```
