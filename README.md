# ksmith Local Dev Environment

Local development stack for exercising `ksmith` without external VPS instances:
- `dev/docker-compose.dind.yml`: 3-node Docker-in-Docker Swarm (`swarm-manager`, `swarm-worker-1`, `swarm-worker-2`) with `./dev/workspace` mounted to `/workspace` in every node.
- `dev/docker-compose.rustfs.yml`: `rustfs/rustfs:latest` S3-compatible object store for OpenDAL backup/restore testing.
- `dev/examples/`: Standalone `producer` and `consumer` example binaries (`ksmith-dev-examples`).

All commands below assume you run them from the repository root (`./`).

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
DOCKER_HOST=tcp://localhost:2375 cargo run -p ksmith-cli -- init \
  --config ./dev/workspace/ksmith.toml \
  --stack-dir ./dev/workspace/ksmith-stack \
  --cert-dir ./dev/workspace/ksmith-certs \
  --cluster-name dev-cluster \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --advertise-addr 10.0.0.1 \
  --enable-auth
```

Omitting `:role` defaults each node to `combined` (controller + broker), giving the 3-controller KRaft quorum required for multi-node clusters. If you want to inspect the generated `ksmith.toml` and stack files without deploying, pass `--dry-run`.

## 3. Configure rustfs (S3-Compatible Object Storage)

`rustfs` is already started by `./scripts/compose-up.sh`:

- S3 API endpoint: `http://localhost:9000`
- Web console: `http://localhost:9001`
- Access key: `rustfs`
- Secret key: `rustfs`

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

Run backup and restore commands against the configured `rustfs` target:

```bash
cargo run -p ksmith-cli -- backup create
cargo run -p ksmith-cli -- backup list
cargo run -p ksmith-cli -- backup restore
```

## 4. Run Example Producer and Consumer

Plaintext defaults (`BOOTSTRAP_SERVERS=localhost:9092`, `KAFKA_TOPIC=dev-events`):

```bash
cargo run -p ksmith-dev-examples --example producer
cargo run -p ksmith-dev-examples --example consumer
```

With SASL_SSL (`SCRAM-SHA-512`):

```bash
export BOOTSTRAP_SERVERS=localhost:9092
export KAFKA_TOPIC=dev-events
export KAFKA_CA_CERT=./dev/workspace/ksmith-certs/ca.crt
export KAFKA_SASL_USERNAME=admin
export KAFKA_SASL_PASSWORD=your-password

KAFKA_MESSAGE="hello over sasl_ssl" \
  cargo run -p ksmith-dev-examples --example producer

KAFKA_MAX_MESSAGES=1 KAFKA_TIMEOUT_SECS=10 \
  cargo run -p ksmith-dev-examples --example consumer
```

Supported environment variables:
- `BOOTSTRAP_SERVERS` (default `localhost:9092`)
- `KAFKA_TOPIC` (default `dev-events`)
- `KAFKA_MESSAGE` (producer only; default `"hello from ksmith dev producer"`)
- `KAFKA_MAX_MESSAGES` (consumer only; default `1`)
- `KAFKA_TIMEOUT_SECS` (consumer only; default `10`)
- `KAFKA_CA_CERT` (optional CA PEM file path)
- `KAFKA_SASL_USERNAME` (optional SCRAM-SHA-512 username)
- `KAFKA_SASL_PASSWORD` (optional SCRAM-SHA-512 password)

## 5. Tear Down

```bash
./scripts/compose-down.sh
```
