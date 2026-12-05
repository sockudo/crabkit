//! `crabkit` — drop-in LiveKit server.
//!
//! Accepts livekit-server's command line: its global options and their
//! environment variables, its subcommands (`generate-keys`, `ports`,
//! `list-nodes`, `help-verbose`, `create-join-token`), and the generated
//! per-key configuration flags and `LIVEKIT_*` variables.

#[cfg(all(feature = "mimalloc", not(any(feature = "jemalloc", feature = "snmalloc"))))]
#[global_allocator]
static GLOBAL: mimalloc::MiMalloc = mimalloc::MiMalloc;

#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

#[cfg(all(feature = "snmalloc", not(feature = "jemalloc")))]
#[global_allocator]
static GLOBAL: snmalloc_rs::SnMalloc = snmalloc_rs::SnMalloc;

use std::process::ExitCode;

use clap::{Parser, Subcommand};
use crabkit_config::generated::{self, Kind};
use crabkit_config::{Config, NodeIp, PortRange};

mod cli;

/// livekit-server's command line (urfave/cli) with clap: the same global
/// options and environment variables, the same subcommands, and LiveKit's
/// generated configuration flags (`--rtc.force_tcp`, `LIVEKIT_RTC_FORCE_TCP`).
#[derive(Parser, Debug)]
#[command(
    name = "crabkit",
    about = "crabkit — LiveKit-compatible SFU",
    long_about = "crabkit — LiveKit-compatible SFU\n\nrun without subcommands to start the server",
    version = crabkit_service::VERSION,
    disable_version_flag = true,
    after_help = "Every configuration key is also a flag and an environment variable \
(e.g. --rtc.force_tcp / LIVEKIT_RTC_FORCE_TCP); see `crabkit help-verbose`."
)]
struct Cli {
    /// IP address to listen on, use flag multiple times to specify multiple addresses
    #[arg(long, value_name = "ADDR")]
    bind: Vec<String>,
    /// path to LiveKit config file
    #[arg(long, value_name = "FILE", env = "LIVEKIT_CONFIG_FILE")]
    config: Option<String>,
    /// LiveKit config in YAML, typically passed in as an environment var in a container
    #[arg(long, value_name = "YAML", env = "LIVEKIT_CONFIG", hide_env_values = true)]
    config_body: Option<String>,
    /// path to file that contains API keys/secrets
    #[arg(long, value_name = "FILE")]
    key_file: Option<String>,
    /// api keys (key: secret\n)
    #[arg(long, env = "LIVEKIT_KEYS", hide_env_values = true)]
    keys: Option<String>,
    /// region of the current node. Used by regionaware node selector
    #[arg(long, env = "LIVEKIT_REGION")]
    region: Option<String>,
    /// IP address of the current node, used to advertise to clients. Automatically determined by default
    #[arg(long, env = "NODE_IP")]
    node_ip: Option<String>,
    /// UDP port(s) to use for WebRTC traffic (crabkit: the base port, one per core)
    #[arg(long, env = "UDP_PORT")]
    udp_port: Option<String>,
    /// host (incl. port) to redis server
    #[arg(long, env = "REDIS_HOST")]
    redis_host: Option<String>,
    /// password to redis
    #[arg(long, env = "REDIS_PASSWORD", hide_env_values = true)]
    redis_password: Option<String>,
    /// tls cert file for TURN server
    #[arg(long, value_name = "FILE", env = "LIVEKIT_TURN_CERT")]
    turn_cert: Option<String>,
    /// tls key file for TURN server
    #[arg(long, value_name = "FILE", env = "LIVEKIT_TURN_KEY")]
    turn_key: Option<String>,
    /// write CPU profile to file (accepted for compatibility; use `perf` with crabkit)
    #[arg(long, value_name = "FILE")]
    cpuprofile: Option<String>,
    /// write memory profile to file (accepted for compatibility)
    #[arg(long, value_name = "FILE")]
    memprofile: Option<String>,
    /// sets log-level to debug, loopback binding and placeholder keys. insecure for production
    #[arg(long)]
    dev: bool,
    /// disables strict config parsing (crabkit always ignores unknown keys)
    #[arg(long, hide = true)]
    disable_strict_config: bool,
    /// HTTP/WebSocket port
    #[arg(long)]
    port: Option<u16>,
    /// shards (cores) to use; 0 = all (crabkit)
    #[arg(long)]
    threads: Option<usize>,
    /// print the version
    #[arg(short = 'v', short_alias = 'V', long, action = clap::ArgAction::Version)]
    version: Option<bool>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand, Debug)]
enum Command {
    /// generates an API key and secret pair
    GenerateKeys,
    /// print ports that server is configured to use
    Ports,
    /// list all nodes
    ListNodes,
    /// prints app help, including all generated configuration flags
    HelpVerbose,
    /// create a room join token for development use
    #[command(hide = true)]
    CreateJoinToken {
        /// name of room to join
        #[arg(long)]
        room: String,
        /// identity of participant that holds the token
        #[arg(long)]
        identity: String,
        /// creates a hidden participant that can only subscribe
        #[arg(long)]
        recorder: bool,
    },
}

/// Pull LiveKit's generated configuration flags out of the arguments
/// (`--rtc.force_tcp`, `--room.empty_timeout=60`, `--log_level debug`).
/// (arguments for clap, generated `(key, value)` overrides)
type SplitArgs = (Vec<String>, Vec<(String, String)>);

fn split_generated(args: Vec<String>) -> Result<SplitArgs, String> {
    let keys = generated::generated_keys();
    let mut rest = Vec::with_capacity(args.len());
    let mut overrides = Vec::new();
    let mut it = args.into_iter();
    if let Some(prog) = it.next() {
        rest.push(prog);
    }
    while let Some(arg) = it.next() {
        let Some(flag) = arg.strip_prefix("--").filter(|f| !f.is_empty()) else {
            rest.push(arg);
            continue;
        };
        let (name, inline) = match flag.split_once('=') {
            Some((n, v)) => (n.to_owned(), Some(v.to_owned())),
            None => (flag.to_owned(), None),
        };
        // clap's own flags use dashes; generated ones are the YAML keys
        let Some(key) = keys.iter().find(|k| k.name == name && (name.contains('.') || name.contains('_') || !cli::is_base_flag(&name)))
        else {
            if name.contains('.') {
                return Err(format!("flag provided but not defined: -{name}"));
            }
            rest.push(arg);
            continue;
        };
        let value = match (inline, key.kind) {
            (Some(v), _) => v,
            (None, Kind::Bool) => "true".into(),
            (None, _) => it.next().ok_or_else(|| format!("flag needs an argument: --{name}"))?,
        };
        overrides.push((name, value));
    }
    Ok((rest, overrides))
}

/// `LIVEKIT_<KEY>` environment variables of the generated flags.
fn env_overrides() -> Vec<(String, String)> {
    generated::generated_keys()
        .into_iter()
        .filter_map(|k| std::env::var(k.env_var()).ok().map(|v| (k.name, v)))
        .collect()
}

fn load_config(a: &Cli, overrides: &[(String, String)]) -> Result<Config, String> {
    // YAML (livekit-server's format) or TOML: by extension, or by content
    // for --config-body / LIVEKIT_CONFIG
    let (body, path) = if let Some(b) = &a.config_body {
        (b.clone(), None)
    } else if let Some(path) = &a.config {
        (std::fs::read_to_string(path).map_err(|e| format!("reading {path}: {e}"))?, Some(path.as_str()))
    } else {
        (String::new(), None)
    };
    let mut c = Config::parse(&body, path).map_err(|e| e.to_string())?;
    // generated flags first, base flags after (livekit `updateFromCLI`)
    let mut all = env_overrides();
    all.extend_from_slice(overrides);
    c.apply_overrides(&all).map_err(|e| e.to_string())?;
    if let Some(k) = &a.keys {
        c.keys.extend(Config::parse_keys(k).map_err(|_| {
            "Could not parse keys, it needs to be exactly, \"key: secret\", including the space".to_owned()
        })?);
    }
    if let Some(f) = &a.key_file {
        c.key_file = f.clone();
    }
    if let Some(r) = &a.region {
        c.region = r.clone();
    }
    if let Some(h) = &a.redis_host {
        c.redis.address = h.clone();
    }
    if let Some(p) = &a.redis_password {
        c.redis.password = p.clone();
    }
    if let Some(f) = &a.turn_cert {
        c.turn.cert_file = f.clone();
    }
    if let Some(f) = &a.turn_key {
        c.turn.key_file = f.clone();
    }
    if let Some(ip) = &a.node_ip {
        c.rtc.node_ip = NodeIp::parse(ip)?;
    }
    if let Some(p) = &a.udp_port {
        c.rtc.udp_port = PortRange::parse(p)?;
    }
    if !a.bind.is_empty() {
        c.bind_addresses = a.bind.clone();
    }
    if let Some(p) = a.port {
        c.port = p;
    }
    if let Some(t) = a.threads {
        c.crabkit.threads = t;
    }
    if a.dev || c.development {
        c.apply_dev_mode();
    }
    Ok(c)
}

fn init_logging_with(json: bool, level: &str) {
    use tracing_subscriber::filter::{LevelFilter, Targets};
    use tracing_subscriber::prelude::*;
    let lvl = match level.to_ascii_lowercase().as_str() {
        "trace" => LevelFilter::TRACE,
        "debug" => LevelFilter::DEBUG,
        "warn" | "warning" => LevelFilter::WARN,
        "error" => LevelFilter::ERROR,
        _ => LevelFilter::INFO,
    };
    // WebRTC internals are noisy; CRABKIT_LOG_DEPS=1 logs them at `lvl` too
    let deps = if std::env::var_os("CRABKIT_LOG_DEPS").is_some() { lvl } else { LevelFilter::WARN.min(lvl) };
    let filter = Targets::new()
        .with_default(lvl)
        .with_target("str0m", deps)
        .with_target("dimpl", deps)
        .with_target("is", deps)
        .with_target("sctp_proto", deps);
    // `logging.json: true`: one JSON object per line, for log pipelines
    let (json_layer, text_layer) = if json {
        (Some(tracing_subscriber::fmt::layer().json().flatten_event(true).with_current_span(false)), None)
    } else {
        (None, Some(tracing_subscriber::fmt::layer().compact()))
    };
    tracing_subscriber::registry().with(json_layer).with(text_layer).with(filter).init();
}

/// Block SIGINT/SIGTERM/SIGQUIT for this thread (and threads spawned later).
#[cfg(target_os = "linux")]
fn shutdown_signals() -> libc::sigset_t {
    // SAFETY: sigset_t is plain data initialised by sigemptyset; the calls only
    // touch the set and this thread's signal mask.
    unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGQUIT] {
            libc::sigaddset(&mut set, sig);
        }
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        set
    }
}

/// LiveKit's shutdown: the first signal drains (no new rooms, wait for the
/// participants to leave), a second one closes everything immediately.
#[cfg(target_os = "linux")]
fn run_until_shutdown(server: &crabkit_service::Server, signals: &libc::sigset_t) {
    let mut draining = false;
    let mut waited = 0u32;
    let max_drain = server.max_drain_time();
    loop {
        let timeout = libc::timespec { tv_sec: 1, tv_nsec: 0 };
        // SAFETY: valid set and timespec; siginfo is optional.
        let sig = unsafe { libc::sigtimedwait(signals, std::ptr::null_mut(), &timeout) };
        if sig > 0 {
            if draining {
                tracing::info!(signal = sig, "exit requested again, closing all rooms");
                break;
            }
            draining = true;
            server.drain();
            tracing::info!(signal = sig, "exit requested, draining (signal again to force)");
        }
        if draining {
            let n = server.participants();
            if n == 0 {
                break;
            }
            if waited.is_multiple_of(5) {
                tracing::info!(participants = n, "waiting for participants to exit");
            }
            waited += 1;
            // stay inside the orchestrator's grace period, so the cleanup
            // below runs instead of a SIGKILL
            if !max_drain.is_zero() && u64::from(waited) >= max_drain.as_secs().max(1) {
                tracing::info!(participants = n, "drain time exceeded, closing all rooms");
                break;
            }
        }
    }
    server.shutdown();
    tracing::info!("shut down");
}

/// Block SIGINT/SIGTERM/SIGQUIT for this thread (and threads spawned later),
/// then take them on one dedicated thread: sigtimedwait does not exist on
/// macOS, so a `sigwait` loop forwards each signal over a channel.
#[cfg(not(target_os = "linux"))]
fn shutdown_signals() -> std::sync::mpsc::Receiver<libc::c_int> {
    // SAFETY: sigset_t is plain data initialised by sigemptyset; the calls only
    // touch the set and this thread's signal mask.
    let set = unsafe {
        let mut set: libc::sigset_t = std::mem::zeroed();
        libc::sigemptyset(&mut set);
        for sig in [libc::SIGINT, libc::SIGTERM, libc::SIGQUIT] {
            libc::sigaddset(&mut set, sig);
        }
        libc::pthread_sigmask(libc::SIG_BLOCK, &set, std::ptr::null_mut());
        set
    };
    let (tx, rx) = std::sync::mpsc::channel();
    // spawned after the mask is set, so it inherits it (sigwait requires the
    // signals blocked) like every shard thread spawned later
    let spawned = std::thread::Builder::new().name("crabkit-signals".into()).spawn(move || {
        loop {
            let mut sig: libc::c_int = 0;
            // SAFETY: `set` is an initialised sigset_t owned by this closure
            // and `sig` a valid out pointer for the call.
            let r = unsafe { libc::sigwait(&set, &mut sig) };
            if r != 0 {
                tracing::error!(errno = r, "sigwait failed, shutdown signals are no longer handled");
                break;
            }
            if tx.send(sig).is_err() {
                break; // main loop gone
            }
        }
    });
    if let Err(e) = spawned {
        tracing::error!("failed to spawn the signal thread: {e}");
    }
    rx
}

/// LiveKit's shutdown: the first signal drains (no new rooms, wait for the
/// participants to leave), a second one closes everything immediately.
/// Same loop as the Linux one; a 1 s receive timeout stands in for
/// sigtimedwait's EAGAIN.
#[cfg(not(target_os = "linux"))]
fn run_until_shutdown(server: &crabkit_service::Server, signals: &std::sync::mpsc::Receiver<libc::c_int>) {
    use std::sync::mpsc::RecvTimeoutError;
    use std::time::Duration;
    let mut draining = false;
    let mut waited = 0u32;
    let max_drain = server.max_drain_time();
    loop {
        let sig = match signals.recv_timeout(Duration::from_secs(1)) {
            Ok(sig) => Some(sig),
            Err(RecvTimeoutError::Timeout) => None,
            // the signal thread is gone: keep the 1 s drain cadence instead of
            // spinning on an always-ready disconnected channel
            Err(RecvTimeoutError::Disconnected) => {
                std::thread::sleep(Duration::from_secs(1));
                None
            }
        };
        if let Some(sig) = sig {
            if draining {
                tracing::info!(signal = sig, "exit requested again, closing all rooms");
                break;
            }
            draining = true;
            server.drain();
            tracing::info!(signal = sig, "exit requested, draining (signal again to force)");
        }
        if draining {
            let n = server.participants();
            if n == 0 {
                break;
            }
            if waited.is_multiple_of(5) {
                tracing::info!(participants = n, "waiting for participants to exit");
            }
            waited += 1;
            // stay inside the orchestrator's grace period, so the cleanup
            // below runs instead of a SIGKILL
            if !max_drain.is_zero() && u64::from(waited) >= max_drain.as_secs().max(1) {
                tracing::info!(participants = n, "drain time exceeded, closing all rooms");
                break;
            }
        }
    }
    server.shutdown();
    tracing::info!("shut down");
}

fn main() -> ExitCode {
    let (args, overrides) = match split_generated(std::env::args().collect()) {
        Ok(x) => x,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let args = Cli::parse_from(args);
    if args.cpuprofile.is_some() || args.memprofile.is_some() {
        eprintln!("crabkit: --cpuprofile/--memprofile are Go profiler options; ignored (use perf or heaptrack)");
    }
    let config = || match load_config(&args, &overrides) {
        Ok(c) => Ok(c),
        Err(e) => {
            eprintln!("config error: {e}");
            Err(ExitCode::FAILURE)
        }
    };
    match &args.command {
        Some(Command::GenerateKeys) => return cli::generate_keys(),
        Some(Command::HelpVerbose) => return cli::help_verbose::<Cli>(),
        Some(Command::Ports) => return config().map_or_else(|e| e, |c| cli::ports(&c)),
        Some(Command::ListNodes) => return config().map_or_else(|e| e, |c| cli::list_nodes(&c)),
        Some(Command::CreateJoinToken { room, identity, recorder }) => {
            return config().map_or_else(|e| e, |c| cli::create_join_token(&c, room, identity, *recorder));
        }
        None => {}
    }
    let config = match config() {
        Ok(c) => c,
        Err(code) => return code,
    };
    init_logging_with(config.logging.json, config.effective_log_level());
    // handled synchronously below; blocked before the shard threads spawn so
    // they inherit the mask and never take the signal themselves
    let signals = shutdown_signals();
    match crabkit_service::Server::start(config) {
        Ok(server) => {
            run_until_shutdown(&server, &signals);
            ExitCode::SUCCESS
        }
        Err(e) => {
            tracing::error!("failed to start: {e}");
            ExitCode::FAILURE
        }
    }
}
