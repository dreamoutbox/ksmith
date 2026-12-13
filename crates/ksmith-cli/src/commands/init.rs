use std::io::{self, IsTerminal};
use std::path::PathBuf;

use anyhow::{Context, bail};
use clap::Args;
use dialoguer::{Input, Select};
use ksmith_auth::{SASL_PASSWORD_ENV, generate_cluster_certs, generate_password};
use ksmith_backup::{
    SystemCrontabRunner, install_crontab_entry, render_crontab_entry, validate_cron_expression,
};
use ksmith_config::{
    ClusterConfig, NodeConfig, NodeRole, TopicDefaults, generate_cluster_id,
    validate_cluster_config,
};
use ksmith_swarm::{
    STACK_COMPOSE_FILENAME, ShellCommandRunner, deploy_stack, fetch_join_token, generate_stack,
    health_check_brokers, init_swarm, join_swarm, write_stack_files,
};

const DEFAULT_CLUSTER_NAME: &str = "ksmith-cluster";
const DEFAULT_STACK_DIR: &str = "./ksmith-stack";
const SWARM_MANAGER_PORT: u16 = 2377;
const MULTI_NODE_DEFAULT_PARTITIONS: i32 = 3;
const MULTI_NODE_DEFAULT_RF: i32 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TopologyChoice {
    SingleNode,
    MultiNode,
}

/// Arguments for `ksmith init`.
#[derive(Debug, Args)]
pub struct InitArgs {
    /// Path to write the cluster configuration file.
    #[arg(long, default_value = "./ksmith.toml")]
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
    let interactive = args.cluster_name.is_none()
        && args.nodes.is_none()
        && io::stdin().is_terminal()
        && io::stdout().is_terminal();

    let (cluster_name, nodes_spec) = if interactive {
        prompt_cluster_setup()?
    } else {
        (
            args.cluster_name
                .clone()
                .unwrap_or_else(|| DEFAULT_CLUSTER_NAME.to_string()),
            args.nodes.clone(),
        )
    };

    let mut config = build_cluster_config(&cluster_name, nodes_spec.as_deref())?;
    let generated_admin_pw = configure_auth(&mut config, &args)?;
    configure_backup_schedule(&mut config, &args)?;
    config.save_if_absent(&args.config, args.force)?;

    let generated = generate_stack(&config)?;
    write_stack_files(&args.stack_dir, &generated)?;

    if !args.dry_run && !args.no_deploy {
        deploy_cluster(&config, &args).await?;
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

async fn deploy_cluster(config: &ClusterConfig, args: &InitArgs) -> anyhow::Result<()> {
    let runner = ShellCommandRunner;
    init_swarm(&runner, args.advertise_addr.as_deref()).await?;

    if config.nodes.len() > 1 {
        let manager_host = args
            .advertise_addr
            .as_deref()
            .unwrap_or(config.nodes[0].host.as_str());
        let manager_addr = format!("{manager_host}:{SWARM_MANAGER_PORT}");

        for node in config.nodes.iter().skip(1) {
            let token = fetch_join_token(&runner, node.role).await?;
            join_swarm(&runner, &node.host, &manager_addr, &token).await?;
        }
    }

    let compose_path = args.stack_dir.join(STACK_COMPOSE_FILENAME);
    deploy_stack(&runner, &config.cluster_name, &compose_path).await?;
    health_check_brokers(&runner, &config.cluster_name, config.broker_nodes().len()).await?;

    Ok(())
}

fn prompt_cluster_setup() -> anyhow::Result<(String, Option<String>)> {
    let cluster_name: String = Input::new()
        .with_prompt("Cluster name")
        .default(DEFAULT_CLUSTER_NAME.to_string())
        .interact_text()?;

    let choice_idx = Select::new()
        .with_prompt("Cluster topology")
        .items(&[
            "Single-node (localhost combined controller+broker)",
            "Multi-node (3+ hosts with dedicated controller quorum)",
        ])
        .default(0)
        .interact()?;

    let topology = if choice_idx == 0 {
        TopologyChoice::SingleNode
    } else {
        TopologyChoice::MultiNode
    };

    if topology == TopologyChoice::SingleNode {
        return Ok((cluster_name, None));
    }

    let nodes_input: String = Input::new()
        .with_prompt("Comma-separated nodes (<host> or <host>:<role>)")
        .interact_text()?;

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

    let mut parts = vec![
        "ksmith init".to_string(),
        format!("--cluster-name {}", config.cluster_name),
        format!("--nodes {nodes_arg}"),
        format!("--config {}", args.config.display()),
        format!("--stack-dir {}", args.stack_dir.display()),
    ];

    if let Some(addr) = &args.advertise_addr {
        parts.push(format!("--advertise-addr {addr}"));
    }
    if args.force {
        parts.push("--force".to_string());
    }
    if args.dry_run {
        parts.push("--dry-run".to_string());
    }
    if args.no_deploy {
        parts.push("--no-deploy".to_string());
    }
    if config.auth.enabled {
        parts.push("--enable-auth".to_string());
        parts.push(format!("--cert-dir {}", config.auth.cert_dir.display()));
        parts.push(format!("--admin-user {}", config.auth.admin_user));
    }
    if let Some(schedule) = &config.backup.schedule {
        parts.push(format!("--backup-schedule '{schedule}'"));
    }

    parts.join(" ")
}
