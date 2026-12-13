# ksmith Local Dev Environment

Local development stack for exercising `ksmith` without external VPS instances:
- `dev/docker-compose.dind.yml`: 3-node Docker-in-Docker Swarm (`swarm-manager`, `swarm-worker-1`, `swarm-worker-2`) initialized by `swarm-init`.
- `dev/docker-compose.rustfs.yml`: `rustfs/rustfs:latest` S3-compatible object store for OpenDAL backup/restore testing.
- `dev/examples/`: Standalone `producer` and `consumer` example binaries (`ksmith-dev-examples`).

All commands below assume you run them from the repository root (`./`).

## 1. Start the 3-node DIND Swarm

```bash
./scripts/dind-up.sh
```

Wait for `swarm-init` to finish joining all nodes, then verify the swarm via the exposed manager socket:

```bash
docker compose -f dev/docker-compose.dind.yml logs swarm-init
DOCKER_HOST=tcp://localhost:2375 docker node ls
```

## 2. Deploy Kafka onto the DIND Swarm with `ksmith init`

Point `DOCKER_HOST` at the DIND swarm manager (`tcp://localhost:2375`) when running `ksmith init`:

```bash
DOCKER_HOST=tcp://localhost:2375 cargo run -p ksmith-cli -- init \
  --cluster-name dev-cluster \
  --nodes swarm-manager:controller,swarm-worker-1:broker,swarm-worker-2:broker \
  --advertise-addr swarm-manager \
  --enable-auth
```

If you want to inspect the generated `ksmith.toml` and stack files without deploying, pass `--dry-run`.

## 3. Start rustfs (S3-Compatible Object Storage)

```bash
./scripts/rustfs-up.sh
```

- S3 API endpoint: `http://localhost:9000`
- Web console: `http://localhost:9001`
- Access key: `rustfs`
- Secret key: `rustfs`

Create a bucket (for example `kafka-backups`) in the console or via an S3 client, then configure `[backup]` in `./ksmith.toml` to point at `rustfs`:

```toml
[backup]
backend = "s3"
s3_endpoint = "http://localhost:9000"
s3_bucket = "kafka-backups"
s3_region = "us-east-1"
s3_access_key = "rustfs"
s3_secret_key = "rustfs"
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
export KAFKA_CA_CERT=./ksmith-certs/ca.crt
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
./scripts/dind-down.sh
./scripts/rustfs-down.sh
```
