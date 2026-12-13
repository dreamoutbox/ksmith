# PLAN-ksmith

Rust CLI (`ksmith`) to deploy and manage a KRaft-mode Kafka cluster on Docker Swarm
(single VPS or multi-VPS), with SASL_SSL client auth, topic/partition/message
inspection, and scheduled full/per-topic backup+restore via OpenDAL (local fs + S3).
Includes a standalone reusable Rust Kafka-consumer library crate.

Greenfield project — no existing repo to explore, so phase 0 establishes structure.

**Target Kafka version: 4.4.x** (latest stable as of writing). Pinned specifically
because it supports KIP-853 dynamic KRaft controller quorums — add/remove-controller
without a cluster bounce — which `ksmith node add/remove` (Phase 2) depends on. New
clusters formatted by `ksmith init` must omit `controller.quorum.voters` and instead
use `--standalone` (single node) or `--initial-controllers` (multi-node) at format
time so the quorum is dynamic from creation, not just dynamic-capable.

## Workspace layout (established in Phase 0, evolves through later phases)

```
ksmith/
  Cargo.toml                 # workspace
  crates/
    ksmith-cli/               # binary: clap commands, interactive prompts
    ksmith-config/            # ./ksmith.toml schema + read/write
    ksmith-swarm/             # docker swarm init + stack file generation
    ksmith-admin/             # topic/partition admin ops (rdkafka AdminClient)
    ksmith-auth/              # SASL_SSL cert + user/password provisioning
    ksmith-backup/            # OpenDAL-backed backup/restore (full + per-topic)
    kafka-tail/               # standalone reusable consumer library (name TBD by you)
  dev/
    docker-compose.dind.yml   # 3-node DIND swarm simulation
    docker-compose.rustfs.yml # S3-compatible sim via rustfs
    examples/
      producer.rs
      consumer.rs
```

### Phase 0: Workspace scaffold [STATUS: DONE]
- Goal: Cargo workspace builds; crate boundaries exist; CLI prints help.
- Tasks:
  - [x] `cargo new` workspace root + member crates listed above (empty impls)
  - [x] `ksmith-cli` wires `clap` with all subcommands as stubs (no logic)
  - [x] Shared workspace lints/edition/MSRV pinned in root `Cargo.toml`
  - [x] `dev/` directory created with placeholder compose files (not yet functional)
- Done when: `cargo build --workspace` succeeds; `ksmith --help` lists all subcommands.

### Phase 1: Config — `ksmith.toml` [STATUS: DONE]
- Goal: Cluster settings persisted and loaded from `./ksmith.toml`.
- Tasks:
  - [x] Define schema in `ksmith-config`: node list (host, role), KRaft cluster id,
        replication defaults, auth settings placeholder, backup target placeholder
  - [x] Serde (de)serialization with validation (odd controller count check, etc.)
  - [x] `ksmith init` (no-op beyond this phase): writes default `ksmith.toml` if absent,
        errors clearly if present and `--force` not passed
- Done when: `cargo test -p ksmith-config` passes; running `ksmith init` twice without
  `--force` is a clean error, not a crash.

### Phase 2: Swarm bring-up (single + multi VPS) [STATUS: DONE]
- Goal: `ksmith init` actually creates/joins a Docker Swarm and deploys the Kafka stack.
- Tasks:
  - [x] `ksmith-swarm`: wraps `docker swarm init` / `join` via shell-out, idempotent
        (detect already-in-swarm state)
  - [x] Branch stack generation on node count: 1 node → combined controller+broker;
        ≥3 nodes → dedicated controller quorum (odd count) + broker services
  - [x] Generate KRaft `CLUSTER_ID`, controller quorum voters string, broker configs
  - [x] `docker stack deploy` the generated compose; health-check brokers come up
  - [x] Interactive mode: `ksmith init` with no flags prompts for node list/roles,
        then prints the fully-flagged equivalent command at the end
  - [x] `ksmith node add <host> [--role broker|controller]`: joins the swarm, deploys
        a new broker service; for `--role controller`, additionally calls the
        `AdminClient` equivalent of `kafka-metadata-quorum.sh add-controller` (live
        dynamic quorum reconfig — no bounce needed on 4.4.x with a dynamic quorum)
  - [x] `ksmith node remove <host>`: for a broker — trigger partition reassignment off
        it first, then drain and remove from swarm; for a controller — call the
        `remove-controller` equivalent before removal; refuse removal if it would
        break quorum (e.g. dropping below 3 controllers) without `--force`
- Done when: on a single VPS, `ksmith init` produces a running single-broker KRaft
  cluster; a 3-node config produces a running 3-broker/3-controller cluster (manually
  verified against `dev/` DIND sim from Phase 11, or `docker service ls` here);
  `ksmith node add`/`remove` correctly grows/shrinks a running dev cluster without
  data loss on remaining partitions.

### Phase 3: Topic/partition admin [STATUS: DONE]
- Goal: `ksmith topic` and `ksmith partitions` commands work end-to-end.
- Tasks:
  - [x] `ksmith-admin`: `rdkafka` AdminClient wrapper — create/describe/delete topic
  - [x] `ksmith topic create <name>` with defaults (e.g. 3 partitions / RF=3, or 1/1 for
        single-node) overridable via `--partitions`/`--replication-factor`
  - [x] `ksmith topic get <name>`, `ksmith topic delete <name>`
  - [x] `ksmith partitions get <name>` — leader/ISR/offsets per partition
- Done when: integration test against the dev cluster (Phase 11, or a local single-node
  cluster) creates, describes, and deletes a topic; partition inspection shows correct
  leader/replica info.

### Phase 4: Client auth — SASL_SSL (SCRAM-SHA-512) [STATUS: DONE]
- Goal: cluster enforces user/password + SSL for producer/consumer clients.
- Note: correction from earlier feedback — librdkafka itself is mature and well-tested
  for SASL_SSL (PLAIN, SCRAM-256/512, GSSAPI, OAUTHBEARER); it was the *pure-Rust*
  client alternatives that are immature here, not librdkafka. librdkafka is fine.
  Locking in **SASL/SCRAM-SHA-512 over SASL_SSL**: Kafka-native, password-based (as
  you wanted), and salted/challenge-response (actual password never crosses the wire,
  unlike PLAIN) — mature support on both librdkafka and Kafka's own AdminClient APIs.
- Tasks:
  - [x] `ksmith-auth`: generate/manage CA + broker certs for SSL
  - [x] SASL/SCRAM-SHA-512 user provisioning via AdminClient (`kafka-configs
        --alter --add-config 'SCRAM-SHA-512=[...]'` equivalent via rdkafka AdminClient)
  - [x] Extend `ksmith.toml` with auth section; `ksmith init` wires brokers for SASL_SSL
  - [x] CLI command (or `init` flag) to add/rotate a client user+password
- Done when: a client configured with the generated cert + SCRAM credentials can
  connect; an unauthenticated/wrong-password client is rejected.

### Phase 5: `kafka-tail` — reusable consumer library crate [STATUS: DONE]
- Goal: standalone library (usable outside this workspace) for fetching messages.
- Tasks:
  - [x] Public API: `from_beginning()`, `from_offset(partition, offset)`,
        `from_committed(group)`, `latest()`, with `max_messages`/`timeout` options
  - [x] Built on `rdkafka` consumer, exposing a clean async iterator/stream API
  - [x] Unit tests with a mocked/local broker; doc comments + crate-level docs
  - [x] Published internally as a workspace member with its own independent
        `Cargo.toml` (versioned separately so it can be extracted/published later)
- Done when: `cargo test -p kafka-tail` passes; a tiny example in its own `examples/`
  dir fetches messages from a local broker using each offset mode.

### Phase 6: `ksmith producer` / `ksmith consumer` [STATUS: DONE]
- Goal: CLI producer/consumer commands, built on `kafka-tail` + a thin producer wrapper.
- Tasks:
  - [x] `ksmith producer <topic>`: interactive REPL by default; `--message <msg>` or
        stdin pipe for one-shot send
  - [x] `ksmith consumer <topic> [--group] [--from-beginning|--from-offset N|--resume]`
  - [x] Interactive guidance when run with no flags; echo full reusable command after
- Done when: manual run against dev cluster sends and receives a message round-trip
  with SASL_SSL enabled.

### Phase 7: `ksmith messages` inspection [STATUS: DONE]
- Goal: ad-hoc message inspection without committing a consumer group offset.
- Tasks:
  - [x] `ksmith messages <topic> [partition] [--from-offset N] [--limit N]`
  - [x] Uses `kafka-tail` in a non-committing read mode
  - [x] Pretty-print (key/value/headers/timestamp/offset), with `--json` for scripting
- Done when: inspecting a topic/partition shows messages without affecting any
  consumer group's committed offset (verified by checking offsets unchanged).

### Phase 8: Backup — create/list/get [STATUS: DONE]
- Goal: full-cluster and per-topic backups land in local fs or S3 via OpenDAL.
- Tasks:
  - [x] `ksmith-backup`: OpenDAL operator setup for `fs` and `s3` backends
        (backend + credentials from `ksmith.toml`)
  - [x] Backup bundle format: `metadata.json` containing — per-topic configs
        (partitions/RF/retention/etc.), ACLs, SCRAM user list (usernames only, never
        secrets), cluster-level info (KRaft cluster id, broker count/roles,
        `ksmith.toml` snapshot), and optionally consumer-group offsets — plus one
        message-log file per partition (using `kafka-tail` from-beginning reads)
  - [x] `ksmith backup create [name] --scope full|topic <name>` (name defaults to
        timestamp+scope)
  - [x] `ksmith backup list`, `ksmith backup get <name>` (shows bundle metadata/size)
- Done when: a full backup and a per-topic backup both produce a readable bundle in
  both local-fs and S3 (rustfs-simulated) targets; `backup list`/`get` reflect them.

### Phase 9: Restore [STATUS: DONE]
- Goal: `ksmith backup restore <name>` rebuilds topics + replays data.
- Tasks:
  - [x] Recreate topics from `metadata.json` (partitions/RF/configs/ACLs) via
        `ksmith-admin`, skip-or-fail-clearly if topic already exists
  - [x] Replay messages per partition preserving key/value/headers/timestamp
  - [x] Optionally restore consumer-group offsets (flag-gated — explicit opt-in)
- Done when: destroying a topic and restoring from a prior backup reproduces the same
  partition count/config and all messages (verified via `ksmith messages`).

### Phase 10: Cron wiring for backups [STATUS: DONE]
- Goal: scheduled, unattended `ksmith backup create` runs.
- Tasks:
  - [x] Decide mechanism: generate a systemd timer unit, or a crontab line, invoked on
        `ksmith init --backup-schedule <cron-expr>` (document the choice, don't
        reimplement a scheduler in-process)
  - [x] Ensure cron-invoked runs use non-interactive defaults (no prompts, name always
        auto-generated)
- Done when: a generated schedule entry runs `ksmith backup create` unattended and
  produces a timestamped bundle with no stdin interaction required.

### Phase 11: Dev environment — DIND swarm + rustfs + examples [STATUS: DONE]
- Goal: full local dev loop without real VPSes.
- Tasks:
  - [x] `dev/docker-compose.dind.yml`: 3 Docker-in-Docker nodes forming a swarm
  - [x] `dev/docker-compose.rustfs.yml`: rustfs S3-compatible endpoint for the `s3`
        OpenDAL backend
  - [x] `dev/examples/producer.rs` / `consumer.rs`: standalone example binaries (using
        `kafka-tail` + a producer helper) connecting to the dev cluster with sample
        SASL_SSL credentials
  - [x] README in `dev/` describing the up/down flow
- Done when: `docker compose -f dev/docker-compose.dind.yml up` gives a 3-node swarm
  that `ksmith init` (pointed at it) can deploy Kafka onto; example producer/consumer
  round-trip a message against it; S3 backend backup/restore works against rustfs.

### Phase 12: Interactive-mode polish across all commands [STATUS: TODO]
- Goal: every command, invoked with no/insufficient args, prompts and then echoes the
  equivalent full command.
- Tasks:
  - [ ] Shared prompt helper in `ksmith-cli` so each command doesn't hand-roll this
  - [ ] Audit every subcommand (`init`, `topic *`, `producer`, `consumer`, `backup *`,
        `partitions get`, `messages`) for missing-arg prompting
  - [ ] Echoed command includes all defaults actually applied (not just user input)
- Done when: running every listed subcommand bare, in a terminal, completes via
  prompts and prints a copy-pasteable fully-flagged command.

## Unknowns, risks, assumptions

- **Confirmed: `rdkafka` (librdkafka bindings)**, kept per your decision — introduces a
  C build dependency, but is the mature choice for SASL_SSL/admin.
- **Confirmed: SASL/SCRAM-SHA-512 over SASL_SSL** (Phase 4) — librdkafka supports this
  well; no remaining ambiguity here.
- **Resolved:** target Kafka pinned to **4.4.x**, which supports KIP-853 dynamic
  quorum — `ksmith node add/remove --role controller` works live, no cluster bounce.
- **Backup-restore offset restoration is opt-in** — restoring consumer-group offsets
  alongside data can surprise running consumers; default is data+topic-config only.
- **Cron mechanism (systemd timer vs crontab)** not decided — depends on target VPS
  OS; Phase 10 should confirm the actual deployment OS before picking.
- **`kafka-tail` crate name is a placeholder** — pick final name before Phase 5 if you
  plan to publish it independently later.
- No existing repo was available to inspect, so build/test commands above are proposed
  (`cargo build/test --workspace` and per-crate) rather than confirmed against a
  toolchain config.
