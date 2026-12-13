use crate::command_echo::CommandEcho;
use crate::prompt::InteractivePrompter;
use std::path::PathBuf;

use anyhow::{Context, bail};
use clap::Args;
use ksmith_auth::{SASL_PASSWORD_ENV, generate_cluster_certs, generate_password};
use ksmith_backup::{
    SystemCrontabRunner, install_crontab_entry, render_crontab_entry, validate_cron_expression,
};
use ksmith_config::{
    ClusterConfig, NodeConfig, NodeRole, TopicDefaults, generate_cluster_id,
    validate_cluster_config,
};
use ksmith_swarm::{
    BrokerHealthProgress, NODE_HOST_LABEL_KEY, STACK_COMPOSE_FILENAME, ShellCommandRunner,
    deploy_stack_with_env, fetch_join_token, generate_stack_for_dir,
    health_check_brokers_with_progress, init_swarm, join_swarm, label_swarm_node,
    list_swarm_nodes, write_stack_files,
};

const DEFAULT_CLUSTER_NAME: &str = "ksmith-cluster";
const DEFAULT_STACK_DIR: &str = "./ksmith-stack";
const SWARM_MANAGER_PORT: u16 = 2377;
const MULTI_NODE_DEFAULT_PARTITIONS: i32 = 3;
const MULTI_NODE_DEFAULT_RF: i32 = 3;
const HEALTH_HEARTBEAT_EVERY_ATTEMPTS: usize = 5;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TopologyChoice {
    SingleNode,
    MultiNode,
}

/// Arguments for `ksmith init`.
#[derive(Debug, Args)]
pub struct InitArgs {
    /// Path to write the cluster configuration file.
    #[arg(skip = PathBuf::from(crate::cli::DEFAULT_CONFIG_PATH))]
    pub config: PathBuf,

    /// Overwrite an existing configuration file if present.
    #[arg(long, default_value_t = false)]
    pub force: bool,

    /// Name assigned to the Kafka cluster and Docker Swarm stack (default: "ksmith-cluster").
    #[arg(long)]
    pub cluster_name: Option<String>,

    /// Comma-separated node list as `<host>` or `<host>:<combined|controller|broker>`.
    #[arg(long)]
    pub nodes: Option<String>,

    /// Comma-separated `<host>:<port>` external client listeners matching broker/combined nodes in order.
    #[arg(long)]
    pub external_addrs: Option<String>,

    /// Directory where `kafka-stack.yml` and `kafka-entrypoint.sh` are written.
    #[arg(long, default_value = DEFAULT_STACK_DIR)]
    pub stack_dir: PathBuf,

    /// Advertise address passed to `docker swarm init` (`--advertise-addr`).
    #[arg(long)]
    pub advertise_addr: Option<String>,

    /// Generate config and stack files without running Docker Swarm commands.
    #[arg(long, default_value_t = false)]
    pub dry_run: bool,

    /// Write config and stack files, skipping Swarm deployment (alias for offline generation).
    #[arg(long, default_value_t = false)]
    pub no_deploy: bool,

    /// Enable SASL_SSL (SCRAM-SHA-512) client authentication and generate TLS certificates.
    #[arg(long, default_value_t = false)]
    pub enable_auth: bool,

    /// Directory where generated CA and broker TLS certificates are stored.
    #[arg(long)]
    pub cert_dir: Option<PathBuf>,

    /// Administrator SASL username provisioned when `--enable-auth` is set.
    #[arg(long)]
    pub admin_user: Option<String>,

    /// Administrator SASL password (generated automatically if omitted).
    #[arg(long)]
    pub admin_password: Option<String>,

    /// 5-field cron expression for unattended full backups (installed via `crontab`).
    #[arg(long)]
    pub backup_schedule: Option<String>,
}

/// Execute `ksmith init` to write `ksmith.toml`, generate stack files, and optionally deploy.
///
/// When invoked in an interactive terminal without `--cluster-name` or `--nodes`, prompts for
/// cluster name and node topology, then prints the equivalent fully-flagged command.
///
/// - `args`: parsed CLI flags controlling config output, topology, stack dir, and deployment.
///
/// # Example
/// ```no_run
/// # async fn example() -> anyhow::Result<()> {
/// use std::path::PathBuf;
/// use ksmith_cli::commands::init::{InitArgs, run};
///
/// run(InitArgs {
///     config: PathBuf::from("./ksmith.toml"),
///     force: false,
///     cluster_name: Some("demo".to_string()),
///     nodes: None,
///     external_addrs: None,
///     stack_dir: PathBuf::from("./ksmith-stack"),
///     advertise_addr: None,
///     dry_run: true,
///     no_deploy: false,
///     enable_auth: false,
///     cert_dir: None,
///     admin_user: None,
///     admin_password: None,
///     backup_schedule: None,
/// }).await?;
/// # Ok(())
/// # }
/// ```
pub async fn run(args: InitArgs) -> anyhow::Result<()> {
    let prompter = InteractivePrompter::from_stdio();
    let interactive = args.cluster_name.is_none()
        && args.nodes.is_none()
        && prompter.is_interactive();

    let (cluster_name, nodes_spec) = if interactive {
        prompt_cluster_setup(&prompter)?
    } else {
        (
            args.cluster_name
                .clone()
                .unwrap_or_else(|| DEFAULT_CLUSTER_NAME.to_string()),
            args.nodes.clone(),
        )
    };

    let mut config = build_cluster_config(&cluster_name, nodes_spec.as_deref())?;
    apply_external_addrs(&mut config, args.external_addrs.as_deref())?;
    let generated_admin_pw = configure_auth(&mut config, &args)?;
    configure_backup_schedule(&mut config, &args)?;
    eprintln!("Writing cluster config to {}...", args.config.display());
    config.save_if_absent(&args.config, args.force)?;

    eprintln!("Generating stack files in {}...", args.stack_dir.display());
    let generated = generate_stack_for_dir(&config, &args.stack_dir)?;
    write_stack_files(&args.stack_dir, &generated)?;

    if !args.dry_run && !args.no_deploy {
        let deploy_password = args
            .admin_password
            .as_deref()
            .or(generated_admin_pw.as_deref());
        deploy_cluster(&config, &args, deploy_password).await?;
    }

    let installed_cron = apply_backup_schedule(&config, &args)?;

    println!("Initialized cluster config at {}", args.config.display());
    println!("Generated stack files in {}", args.stack_dir.display());
    if let Some((entry, installed)) = installed_cron {
        let label = if installed {
            "Installed backup crontab entry"
        } else {
            "Generated backup crontab entry"
        };
        println!("{label}: {entry}");
    }
    if config.auth.enabled {
        println!("Generated TLS certs in {}", config.auth.cert_dir.display());
        if let Some(pw) = generated_admin_pw {
            println!(
                "Provisioned SASL admin user '{}' (password: {pw} — export {SASL_PASSWORD_ENV} before deploying/connecting)",
                config.auth.admin_user
            );
        }
    }
    println!(
        "Equivalent command: {}",
        format_equivalent_command(&args, &config)
    );

    Ok(())
}

fn configure_auth(config: &mut ClusterConfig, args: &InitArgs) -> anyhow::Result<Option<String>> {
    if !args.enable_auth {
        return Ok(None);
    }

    config.auth.enabled = true;
    if let Some(cert_dir) = &args.cert_dir {
        config.auth.cert_dir = cert_dir.clone();
    }
    if let Some(admin_user) = &args.admin_user {
        if admin_user.trim().is_empty() {
            bail!("--admin-user must not be empty");
        }
        config.auth.admin_user = admin_user.clone();
    }

    eprintln!(
        "Generating TLS certificates in {}...",
        config.auth.cert_dir.display()
    );
    let bundle = generate_cluster_certs(config)?;
    bundle.write_to_dir(&config.auth.cert_dir)?;

    if let Some(pw) = &args.admin_password {
        if pw.is_empty() {
            bail!("--admin-password must not be empty");
        }
        return Ok(None);
    }

    if std::env::var(SASL_PASSWORD_ENV)
        .map(|val| !val.is_empty())
        .unwrap_or(false)
    {
        return Ok(None);
    }

    Ok(Some(generate_password(24)))
}

fn configure_backup_schedule(config: &mut ClusterConfig, args: &InitArgs) -> anyhow::Result<()> {
    let Some(expr) = &args.backup_schedule else {
        return Ok(());
    };

    validate_cron_expression(expr)?;
    config.backup.schedule = Some(expr.split_whitespace().collect::<Vec<_>>().join(" "));
    Ok(())
}

fn apply_backup_schedule(
    config: &ClusterConfig,
    args: &InitArgs,
) -> anyhow::Result<Option<(String, bool)>> {
    let Some(expr) = &config.backup.schedule else {
        return Ok(None);
    };

    let ksmith_bin = std::env::current_exe().unwrap_or_else(|_| PathBuf::from("ksmith"));
    if args.dry_run || args.no_deploy {
        let entry = render_crontab_entry(&config.cluster_name, expr, &ksmith_bin, &args.config)?;
        return Ok(Some((entry, false)));
    }

    let runner = SystemCrontabRunner;
    let entry = install_crontab_entry(
        &runner,
        &config.cluster_name,
        expr,
        &ksmith_bin,
        &args.config,
    )?;
    Ok(Some((entry, true)))
}

async fn deploy_cluster(
    config: &ClusterConfig,
    args: &InitArgs,
    deploy_password: Option<&str>,
) -> anyhow::Result<()> {
    let runner = ShellCommandRunner;
    eprintln!("Checking Docker Swarm status...");
    init_swarm(&runner, args.advertise_addr.as_deref()).await?;

    if config.nodes.len() > 1 {
        eprintln!("Inspecting Docker Swarm nodes...");
        let mut swarm_nodes = list_swarm_nodes(&runner).await?;
        let manager_host = args
            .advertise_addr
            .as_deref()
            .unwrap_or(config.nodes[0].host.as_str());
        let manager_addr = format!("{manager_host}:{SWARM_MANAGER_PORT}");

        let mut joined_any = false;
        for node in config.nodes.iter().skip(1) {
            if swarm_nodes
                .iter()
                .any(|existing| existing.matches_host(&node.host))
            {
                continue;
            }
            eprintln!(
                "Joining node '{}' to Docker Swarm ({manager_addr})...",
                node.host
            );
            let token = fetch_join_token(&runner, node.role).await?;
            join_swarm(&runner, &node.host, &manager_addr, &token).await?;
            joined_any = true;
        }

        if joined_any {
            swarm_nodes = list_swarm_nodes(&runner).await?;
        }

        for node in &config.nodes {
            let Some(swarm_node) = swarm_nodes
                .iter()
                .find(|existing| existing.matches_host(&node.host))
            else {
                bail!(
                    "configured node '{}' was not found among active Docker Swarm nodes",
                    node.host
                );
            };
            eprintln!(
                "Labeling Swarm node '{}' ({NODE_HOST_LABEL_KEY}={})...",
                swarm_node.hostname, node.host
            );
            label_swarm_node(&runner, &swarm_node.id, NODE_HOST_LABEL_KEY, &node.host).await?;
        }
    }

    let compose_path = args.stack_dir.join(STACK_COMPOSE_FILENAME);
    let mut deploy_envs: Vec<(&str, &str)> = Vec::new();
    if let Some(password) = deploy_password {
        deploy_envs.push((SASL_PASSWORD_ENV, password));
    }
    eprintln!(
        "Deploying stack '{}' from {}...",
        config.cluster_name,
        compose_path.display()
    );
    deploy_stack_with_env(&runner, &config.cluster_name, &compose_path, &deploy_envs).await?;

    let expected_brokers = config.broker_nodes().len();
    eprintln!(
        "Waiting for {expected_brokers} broker(s) in stack '{}' to become ready...",
        config.cluster_name
    );
    let mut last_snapshot = None;
    health_check_brokers_with_progress(
        &runner,
        &config.cluster_name,
        expected_brokers,
        |progress| {
            if let Some(line) = format_health_progress_line(progress, &mut last_snapshot) {
                eprintln!("{line}");
            }
        },
    )
    .await?;

    Ok(())
}

fn format_health_progress_line(
    progress: &BrokerHealthProgress,
    last_snapshot: &mut Option<(usize, usize, usize)>,
) -> Option<String> {
    let snapshot = (
        progress.ready_brokers,
        progress.ready_controllers,
        progress.total_controllers,
    );
    let changed = *last_snapshot != Some(snapshot);
    let is_heartbeat = progress.attempt % HEALTH_HEARTBEAT_EVERY_ATTEMPTS == 0;

    if !changed && !progress.is_ready() && progress.attempt != 1 && !is_heartbeat {
        return None;
    }

    let previous_was_same = !changed && progress.attempt > 1;
    *last_snapshot = Some(snapshot);

    let counts = if progress.total_controllers > 0 {
        format!(
            "brokers {}/{}, controllers {}/{}",
            progress.ready_brokers,
            progress.expected_brokers,
            progress.ready_controllers,
            progress.total_controllers
        )
    } else {
        format!(
            "brokers {}/{}",
            progress.ready_brokers, progress.expected_brokers
        )
    };

    let status = if progress.is_ready() {
        "Kafka services ready"
    } else if previous_was_same {
        "Still waiting for Kafka services"
    } else {
        "Waiting for Kafka services"
    };

    Some(format!(
        "  [{}/{}] {status} ({counts})",
        progress.attempt, progress.max_attempts
    ))
}

fn prompt_cluster_setup(prompter: &InteractivePrompter) -> anyhow::Result<(String, Option<String>)> {
    let cluster_name = prompter.text_with_default(None, "Cluster name", DEFAULT_CLUSTER_NAME)?;

    let choice_idx = prompter.select_index(
        "Cluster topology",
        &[
            "Single-node (localhost combined controller+broker)",
            "Multi-node (3+ hosts with dedicated controller quorum)",
        ],
        0,
    )?;

    let topology = if choice_idx == 0 {
        TopologyChoice::SingleNode
    } else {
        TopologyChoice::MultiNode
    };

    if topology == TopologyChoice::SingleNode {
        return Ok((cluster_name, None));
    }

    let nodes_input =
        prompter.require_text(None, "Comma-separated nodes (<host> or <host>:<role>)")?;
    Ok((cluster_name, Some(nodes_input)))
}

fn build_cluster_config(
    cluster_name: &str,
    nodes_spec: Option<&str>,
) -> anyhow::Result<ClusterConfig> {
    let Some(raw) = nodes_spec else {
        return Ok(ClusterConfig::default_single_node(cluster_name));
    };

    let entries: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .collect();

    if entries.is_empty() {
        bail!("--nodes must specify at least one node host");
    }

    let parsed: Vec<(&str, Option<NodeRole>)> = entries
        .iter()
        .map(|entry| parse_node_entry(entry))
        .collect::<anyhow::Result<Vec<_>>>()?;

    let any_explicit_role = parsed.iter().any(|(_, role)| role.is_some());
    let all_explicit_role = parsed.iter().all(|(_, role)| role.is_some());

    if any_explicit_role && !all_explicit_role {
        bail!("each entry in --nodes must either omit ':<role>' or specify ':<combined|controller|broker>'");
    }

    if !any_explicit_role {
        if parsed.len() == 1 {
            let mut config = ClusterConfig::default_single_node(cluster_name);
            config.nodes[0].host = parsed[0].0.to_string();
            validate_cluster_config(&config)?;
            return Ok(config);
        }

        let hosts: Vec<String> = parsed.iter().map(|(host, _)| (*host).to_string()).collect();
        return ClusterConfig::default_multi_node(cluster_name, &hosts)
            .context("invalid multi-node host list");
    }

    let nodes: Vec<NodeConfig> = parsed
        .into_iter()
        .enumerate()
        .map(|(idx, (host, role))| {
            let assigned_role = role.unwrap_or(NodeRole::Broker);
            NodeConfig::new((idx as u32) + 1, host, assigned_role)
        })
        .collect();

    let broker_count = nodes.iter().filter(|n| n.role.is_broker()).count();
    let defaults = if broker_count >= MULTI_NODE_DEFAULT_RF as usize {
        TopicDefaults {
            partitions: MULTI_NODE_DEFAULT_PARTITIONS,
            replication_factor: MULTI_NODE_DEFAULT_RF,
        }
    } else {
        TopicDefaults::default()
    };

    let mut config = ClusterConfig::default_single_node(cluster_name);
    config.cluster_id = generate_cluster_id();
    config.nodes = nodes;
    config.defaults = defaults;
    validate_cluster_config(&config)?;
    Ok(config)
}

fn apply_external_addrs(
    config: &mut ClusterConfig,
    external_addrs: Option<&str>,
) -> anyhow::Result<()> {
    let Some(raw) = external_addrs else {
        return Ok(());
    };

    let entries: Vec<&str> = raw
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .collect();

    let broker_indices: Vec<usize> = config
        .nodes
        .iter()
        .enumerate()
        .filter_map(|(idx, node)| node.role.is_broker().then_some(idx))
        .collect();

    if entries.len() != broker_indices.len() {
        bail!(
            "--external-addrs expects {} <host>:<port> entries (one per broker/combined node), got {}",
            broker_indices.len(),
            entries.len()
        );
    }

    for (entry, node_idx) in entries.into_iter().zip(broker_indices) {
        let (host, port) = parse_external_addr(entry)?;
        let node = &mut config.nodes[node_idx];
        node.external_host = Some(host.to_string());
        node.external_port = Some(port);
    }

    validate_cluster_config(config)?;
    Ok(())
}

fn parse_external_addr(entry: &str) -> anyhow::Result<(&str, u16)> {
    let Some((host, port_raw)) = entry.rsplit_once(':') else {
        bail!("external address '{entry}' must be formatted as <host>:<port>");
    };

    let trimmed_host = host.trim();
    if trimmed_host.is_empty() {
        bail!("external address host in '{entry}' must not be empty");
    }

    let port: u16 = port_raw
        .trim()
        .parse()
        .with_context(|| format!("invalid port in external address '{entry}'"))?;
    Ok((trimmed_host, port))
}

fn parse_node_entry(entry: &str) -> anyhow::Result<(&str, Option<NodeRole>)> {
    let Some((host, role_raw)) = entry.rsplit_once(':') else {
        return Ok((entry, None));
    };

    if host.trim().is_empty() {
        bail!("node host in '{entry}' must not be empty");
    }

    let role: NodeRole = role_raw
        .parse()
        .with_context(|| format!("invalid role in node spec '{entry}'"))?;
    Ok((host.trim(), Some(role)))
}

fn format_equivalent_command(args: &InitArgs, config: &ClusterConfig) -> String {
    let nodes_arg: String = config
        .nodes
        .iter()
        .map(|node| format!("{}:{}", node.host, node.role))
        .collect::<Vec<_>>()
        .join(",");

    let external_addrs_arg = config
        .broker_nodes()
        .into_iter()
        .filter_map(|node| Some(format!("{}:{}", node.external_host.as_deref()?, node.external_port?)))
        .collect::<Vec<_>>();
    let external_addrs_flag = (!external_addrs_arg.is_empty()).then(|| external_addrs_arg.join(","));

    let mut echo = CommandEcho::new(&["init"])
        .flag("--cluster-name", &config.cluster_name)
        .flag("--nodes", nodes_arg)
        .optional_flag("--external-addrs", external_addrs_flag.as_deref())
        .path_flag("--config", &args.config)
        .path_flag("--stack-dir", &args.stack_dir)
        .optional_flag("--advertise-addr", args.advertise_addr.as_deref())
        .bool_flag("--force", args.force)
        .bool_flag("--dry-run", args.dry_run)
        .bool_flag("--no-deploy", args.no_deploy);

    if config.auth.enabled {
        echo = echo
            .bool_flag("--enable-auth", true)
            .path_flag("--cert-dir", &config.auth.cert_dir)
            .flag("--admin-user", &config.auth.admin_user);
    }

    echo.optional_flag("--backup-schedule", config.backup.schedule.as_deref())
        .render()
}
