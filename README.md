# ksmith

Deploy and manage KRaft-mode Apache Kafka clusters on Docker Swarm (single-node and multi-node) from a single CLI:

- **Cluster & Node Lifecycle**: Initialize (`ksmith init`) and scale (`ksmith node add/remove`) KRaft-mode Kafka 4.4.x stacks on Docker Swarm, with optional split-horizon external listeners (`--external-addrs`).
- **Security**: Automated TLS certificate generation and `SASL_SSL` (`SCRAM-SHA-512`) user management (`ksmith auth`).
- **Kafka Operations**: Topic, partition, producer, consumer, and message inspection commands (`ksmith topic`, `ksmith partitions`, `ksmith producer`, `ksmith consumer`, `ksmith messages`).
- **Backup & Restore**: OpenDAL-backed full or per-topic backups to local filesystem or S3-compatible storage (`ksmith backup create/list/get/restore`) with interactive restore selection.
- **Shell Autocomplete**: Completion script generation for `bash`, `zsh`, `fish`, `powershell`, and `elvish` (`ksmith autocomplete`).

## Install `ksmith` Locally

Option A: Download a prebuilt binary from GitHub Releases:

```bash
# Linux (x86_64)
mkdir -p ~/.local/bin
curl -fsSL https://github.com/dreamoutbox/ksmith/releases/latest/download/ksmith-x86_64-unknown-linux-gnu.tar.gz \
  | tar -xz -C ~/.local/bin

# macOS (Apple Silicon)
mkdir -p ~/.local/bin
curl -fsSL https://github.com/dreamoutbox/ksmith/releases/latest/download/ksmith-aarch64-apple-darwin.tar.gz \
  | tar -xz -C ~/.local/bin
```

Option B: Build and install from source into `~/.cargo/bin/ksmith`:

```bash
./scripts/install.sh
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

## Quick Start

### 1. Initialize and Deploy a Cluster

Run `ksmith init` against a Docker Swarm manager (either locally or via `DOCKER_HOST`). Omitting `:role` defaults each node to `combined` (controller + broker):

```bash
# Single-node cluster with SASL_SSL enabled
ksmith init \
  --cluster-name my-cluster \
  --nodes 203.0.113.10 \
  --advertise-addr 203.0.113.10 \
  --enable-auth

# Multi-node cluster (3+ odd controllers required for KRaft quorum)
ksmith init \
  --cluster-name my-cluster \
  --nodes 10.0.0.1,10.0.0.2,10.0.0.3 \
  --advertise-addr 10.0.0.1 \
  --enable-auth
```

By default, `ksmith` reads and writes `./ksmith.toml`. Pass `--config <path>` (before or after any subcommand) or export `KSMITH_CONFIG_PATH=<path>` to use a custom location.

### 2. Manage Topics, Partitions, and Messages

When `--enable-auth` is enabled, export `KSMITH_SASL_PASSWORD` (or pass `--password`):

```bash
export KSMITH_SASL_PASSWORD="<admin-password>"

ksmith topic create my-topic --partitions 3 --replication-factor 3
ksmith topic list
ksmith topic get my-topic
ksmith partitions get my-topic

ksmith producer my-topic --message "hello from ksmith"
ksmith consumer my-topic --from-beginning --limit 10
ksmith messages my-topic --limit 20
```

### 3. Manage Cluster Nodes & SCRAM Users

```bash
ksmith node add 10.0.0.4 --role broker
ksmith node remove 10.0.0.4

ksmith auth add-user app-service
ksmith auth list-users
ksmith auth rotate-user app-service
```

### 4. Backup and Restore

Configure `[backup]` in `ksmith.toml` (`local` filesystem or `s3`), then run:

```bash
ksmith backup create
ksmith backup list
ksmith backup restore
```

Running `ksmith backup restore` interactively presents a newest-first list of available backups (plus a custom backup name option).

## Local Development

For contributing and testing against a local 3-node Docker-in-Docker Swarm and `rustfs`, see [dev/README.md](dev/README.md).
