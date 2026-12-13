# VPS End-to-End Test

Run the full `ksmith` `README.md` workflow against a multi-node Linux (`x86_64`) VPS cluster over SSH.

## Prerequisites

- **3+ VPS nodes** in the same VPC/private network (use **4+ nodes** to also test `ksmith node add` / `ksmith node remove`).
- **Firewall / VPC ports** open between nodes:
  - `22/tcp` (SSH from your machine)
  - `2377/tcp`, `7946/tcp`, `7946/udp`, `4789/udp` (Docker Swarm)
  - `9092-9093/tcp`, `19092/tcp` (Kafka client, controller, and external listeners)
- **SSH key access** to each node (defaults to `root`; override with `VPS_SSH_USER`).

## Setup

1. Place your SSH private key(s) in `vps-test/keys/` (gitignored) and restrict permissions:

   ```bash
   chmod 600 vps-test/keys/id_ed25519
   ```

2. Copy [target.template.txt](./target.template.txt) to `vps-test/target.txt` (gitignored) and fill in one node per line as `<public_ip> <private_ip> <ssh_key_path>`:

   ```text
   203.0.113.10  10.104.0.2  vps-test/keys/id_ed25519
   203.0.113.11  10.104.0.3  vps-test/keys/id_ed25519
   203.0.113.12  10.104.0.4  vps-test/keys/id_ed25519
   ```

   Node 1 becomes the Docker Swarm manager and runs the `ksmith` CLI tests.

## Run

```bash
./vps-test/run.sh
```

To use a different target file:

```bash
./vps-test/run.sh path/to/targets.txt
```

Optional environment variables:
- `VPS_SSH_USER` — SSH user on all nodes (default: `root`)
- `KSMITH_SASL_PASSWORD` — admin SASL password passed to `ksmith init` (default: `vps-test-admin-pass-123`)

## What It Runs

1. [remote-install-docker.sh](./remote-install-docker.sh) — installs Docker via `https://get.docker.com` if missing and pre-pulls `apache/kafka:4.4.0` on all nodes.
2. [remote-swarm-init.sh](./remote-swarm-init.sh) & [remote-swarm-join.sh](./remote-swarm-join.sh) — initializes Docker Swarm on node 1 and joins the remaining nodes using their private IPs.
3. [remote-test-readme.sh](./remote-test-readme.sh) — installs the latest `ksmith` release from GitHub on node 1 and runs `autocomplete`, `init --enable-auth`, `topic` / `partitions` / `producer` / `consumer` / `messages`, `node add/remove` (if 4+ nodes), `auth`, and `backup create/list/restore`.
