//! livekit-server's subcommands.

use std::process::ExitCode;
use std::time::Duration;

use crabkit_config::Config;
use crabkit_config::generated::{self, Kind};

/// Base (non-generated) long flags.
pub fn is_base_flag(name: &str) -> bool {
    matches!(
        name,
        "bind"
            | "config"
            | "config-body"
            | "key-file"
            | "keys"
            | "region"
            | "node-ip"
            | "udp-port"
            | "redis-host"
            | "redis-password"
            | "turn-cert"
            | "turn-key"
            | "cpuprofile"
            | "memprofile"
            | "dev"
            | "disable-strict-config"
            | "port"
            | "threads"
            | "version"
            | "help"
    )
}

const BASE62: &[u8; 62] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
const BASE57: &[u8; 57] = b"23456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

fn random_bytes<const N: usize>() -> [u8; N] {
    use aws_lc_rs::rand::SecureRandom;
    let mut b = [0u8; N];
    aws_lc_rs::rand::SystemRandom::new().fill(&mut b).expect("system random");
    b
}

/// base62 of a big-endian number (LiveKit `utils.RandomSecret`: 256 bits).
fn base62(bytes: &[u8]) -> String {
    let mut digits: Vec<u8> = Vec::new();
    let mut num: Vec<u8> = bytes.to_vec();
    while num.iter().any(|&b| b != 0) {
        let mut rem = 0u32;
        for b in num.iter_mut() {
            let acc = (rem << 8) | u32::from(*b);
            *b = (acc / 62) as u8;
            rem = acc % 62;
        }
        digits.push(BASE62[rem as usize]);
    }
    digits.reverse();
    String::from_utf8(digits).unwrap_or_default()
}

/// `generate-keys`
pub fn generate_keys() -> ExitCode {
    let r = random_bytes::<12>();
    let key: String = std::iter::once("API".to_owned())
        .chain(r.iter().map(|b| (BASE57[usize::from(*b) % 57] as char).to_string()))
        .collect();
    println!("API Key:  {key}");
    println!("API Secret:  {}", base62(&random_bytes::<32>()));
    ExitCode::SUCCESS
}

/// `help-verbose`: the help plus every generated configuration flag.
pub fn help_verbose<C: clap::CommandFactory>() -> ExitCode {
    let mut cmd = C::command();
    let _ = cmd.print_long_help();
    println!("\nGENERATED OPTIONS:");
    let keys = generated::generated_keys();
    let width = keys.iter().map(|k| k.name.len() + type_name(k.kind).len() + 4).max().unwrap_or(0);
    for k in keys {
        let flag = format!("--{} {}", k.name, type_name(k.kind));
        let default = match (k.kind, &k.default) {
            (_, Some(d)) => format!(" (default: {d})"),
            (Kind::String | Kind::Any, None) => String::new(),
            (_, None) => " (default: 0)".into(),
        };
        println!("   {flag:<width$}  generated{default} [${}]", k.env_var());
    }
    ExitCode::SUCCESS
}

fn type_name(k: Kind) -> &'static str {
    match k {
        Kind::Bool => "",
        Kind::Int => "int",
        Kind::Float => "float",
        Kind::String | Kind::Any => "string",
    }
}

fn shards(c: &Config) -> usize {
    if c.crabkit.threads > 0 { c.crabkit.threads } else { std::thread::available_parallelism().map_or(1, |n| n.get()) }
}

fn range(base: u16, n: usize) -> String {
    if n <= 1 { base.to_string() } else { format!("{base}-{}", base as usize + n - 1) }
}

/// `ports`: what this configuration binds (crabkit: one ICE port per core).
pub fn ports(c: &Config) -> ExitCode {
    let n = shards(c);
    let mut tcp = vec![format!("{} - HTTP service", c.port)];
    let mut udp = Vec::new();
    if c.rtc.tcp_port != 0 {
        tcp.push(format!("{} - ICE/TCP", range(c.rtc.tcp_port, n)));
    }
    let base = if c.rtc.udp_port.is_set() {
        c.rtc.udp_port.start
    } else if c.rtc.port_range_start > 0 {
        c.rtc.port_range_start
    } else {
        7882
    };
    udp.push(format!("{} - ICE/UDP", range(base, n)));
    if c.turn.enabled {
        if c.turn.tls_port > 0 {
            tcp.push(format!("{} - TURN/TLS", c.turn.tls_port));
        }
        if c.turn.udp_port > 0 {
            udp.push(format!("{} - TURN/UDP", c.turn.udp_port));
        }
    }
    if c.prometheus_port != 0 {
        tcp.push(format!("{} - Prometheus", c.prometheus_port));
    }
    println!("TCP Ports");
    for p in tcp {
        println!("{p}");
    }
    println!("UDP Ports");
    for p in udp {
        println!("{p}");
    }
    ExitCode::SUCCESS
}

/// `create-join-token`
pub fn create_join_token(c: &Config, room: &str, identity: &str, recorder: bool) -> ExitCode {
    let mut keys = c.keys.clone();
    if keys.is_empty() && !c.key_file.is_empty() {
        match std::fs::read_to_string(&c.key_file).map_err(|e| e.to_string()).and_then(|b| {
            Config::parse_keys(&b).map_err(|e| e.to_string())
        }) {
            Ok(k) => keys = k,
            Err(e) => {
                eprintln!("{e}");
                return ExitCode::FAILURE;
            }
        }
    }
    let Some((key, secret)) = keys.into_iter().next() else {
        eprintln!("keys are not configured");
        return ExitCode::FAILURE;
    };
    let mut video = crabkit_auth::VideoGrant { room_join: true, room: room.to_owned(), ..crabkit_auth::VideoGrant::EMPTY };
    if recorder {
        video.hidden = true;
        video.recorder = true;
        video.can_publish = Some(false);
        video.can_publish_data = Some(false);
    }
    let token = crabkit_auth::AccessToken::new(key, secret)
        // grants() replaces the whole grant set, identity included: set it after
        .grants(crabkit_auth::ClaimGrants { video: Some(video), ..Default::default() })
        .identity(identity)
        .ttl(Duration::from_secs(30 * 24 * 3600))
        .to_jwt();
    println!("Token: {token}");
    ExitCode::SUCCESS
}

/// `list-nodes`: the cluster's `nodes` hash as livekit-server prints it.
pub fn list_nodes(c: &Config) -> ExitCode {
    if !c.redis.is_configured() {
        eprintln!("redis is required for list-nodes");
        return ExitCode::FAILURE;
    }
    let opts = c.redis.clone();
    let rt = match tokio::runtime::Builder::new_current_thread().enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let keyspace = c.crabkit.cluster_keyspace;
    let nodes = rt.block_on(async move {
        let r = crabkit_redis::Client::connect(opts).await.map_err(|e| e.to_string())?;
        let ks = crabkit_service::keyspace::Keyspace::new(keyspace);
        let all = ks.all_nodes(&r).await.map_err(|e| e.to_string())?;
        Ok::<_, String>(all.into_iter().map(|(_, n)| n).collect::<Vec<_>>())
    });
    let nodes = match nodes {
        Ok(n) => n,
        Err(e) => {
            eprintln!("{e}");
            return ExitCode::FAILURE;
        }
    };
    let header = [
        "ID",
        "IP Address",
        "Region",
        "CPUs",
        "CPU Usage\nLoad Avg",
        "Memory Used/Total",
        "Rooms",
        "Clients\nTracks In/Out",
        "Bytes/s In/Out\nBytes Total",
        "Packets/s In/Out\nPackets Total",
        "System Dropped Pkts/s\nPkts/s Out/Dropped",
        "Nack/s\nNack Total",
        "Retrans/s\nRetrans Total",
        "Started At\nUpdated At",
    ];
    use Align::{Center as C, Right as R};
    let align = [C, C, C, R, R, R, R, R, R, R, R, R, R, C];
    let rows: Vec<Vec<String>> = nodes.iter().map(node_row).collect();
    print!("{}", render_table(&header, &align, &rows));
    ExitCode::SUCCESS
}

fn node_row(node: &crabkit_proto::Node) -> Vec<String> {
    let s = node.stats.clone().unwrap_or_default();
    let rate = s.rates.first().cloned().unwrap_or_default();
    let state = crabkit_proto::NodeState::try_from(node.state).map_or("SERVING", |x| x.as_str_name());
    let dropped = if rate.sys_packets_out + rate.sys_packets_dropped > 0.0 {
        rate.sys_packets_dropped / (rate.sys_packets_dropped + rate.sys_packets_out)
    } else {
        0.0
    };
    let ts = |t: i64| fmt_utc(t);
    vec![
        format!("{}\n({state})", node.id),
        node.ip.clone(),
        node.region.clone(),
        s.num_cpus.to_string(),
        format!("{:.2} %\n{:.2} {:.2} {:.2}", s.cpu_load * 100.0, s.load_avg_last1min, s.load_avg_last5min, s.load_avg_last15min),
        format!("{} / {}", bytes(s.memory_used), bytes(s.memory_total)),
        s.num_rooms.to_string(),
        format!("{}\n{} / {}", s.num_clients, s.num_tracks_in, s.num_tracks_out),
        format!(
            "{}ps / {}ps\n{} / {}",
            bytes(rate.bytes_in as u64),
            bytes(rate.bytes_out as u64),
            bytes(s.bytes_in),
            bytes(s.bytes_out)
        ),
        format!(
            "{} / {}\n{} / {}",
            comma(rate.packets_in as i64),
            comma(rate.packets_out as i64),
            si(s.packets_in as f64),
            si(s.packets_out as f64)
        ),
        format!("{:.2} %\n{} / {}", dropped * 100.0, gofloat(f64::from(rate.sys_packets_out)), gofloat(f64::from(rate.sys_packets_dropped))),
        format!("{:.2}\n{}", rate.nack_total, si(s.nack_total as f64)),
        format!("{:.2}\n{}", rate.retransmit_packets_out, si(s.retransmit_packets_out as f64)),
        format!("{}\n{}", ts(s.started_at), ts(s.updated_at)),
    ]
}

/// go-humanize `Bytes` (SI units).
fn bytes(n: u64) -> String {
    if n < 10 {
        return format!("{n} B");
    }
    const UNITS: [&str; 7] = ["B", "kB", "MB", "GB", "TB", "PB", "EB"];
    let e = ((n as f64).ln() / 1000f64.ln()).floor() as usize;
    let val = ((n as f64) / 1000f64.powi(e as i32) * 10.0 + 0.5).floor() / 10.0;
    if val < 10.0 { format!("{val:.1} {}", UNITS[e]) } else { format!("{val:.0} {}", UNITS[e]) }
}

/// go-humanize `Comma`.
fn comma(n: i64) -> String {
    let s = n.unsigned_abs().to_string();
    let mut out = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i).is_multiple_of(3) {
            out.push(',');
        }
        out.push(c);
    }
    if n < 0 { format!("-{out}") } else { out }
}

/// go-humanize `SIWithDigits(v, 2, "")`, trimmed.
fn si(v: f64) -> String {
    if v == 0.0 {
        return "0".into();
    }
    const P: [(f64, &str); 5] = [(1e12, "T"), (1e9, "G"), (1e6, "M"), (1e3, "k"), (1.0, "")];
    let (scale, prefix) = P.iter().find(|(s, _)| v.abs() >= *s).copied().unwrap_or((1.0, ""));
    let mut n = format!("{:.2}", v / scale);
    while n.contains('.') && (n.ends_with('0') || n.ends_with('.')) {
        n.pop();
    }
    format!("{n} {prefix}").trim().to_owned()
}

/// Go `%v` of a float64.
fn gofloat(v: f64) -> String {
    if v.fract() == 0.0 && v.abs() < 1e21 { format!("{}", v as i64) } else { format!("{v}") }
}

/// `2006-01-02 15:04:05` (UTC).
fn fmt_utc(t: i64) -> String {
    let days = t.div_euclid(86_400);
    let secs = t.rem_euclid(86_400);
    // civil from days (Howard Hinnant)
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    format!("{y:04}-{m:02}-{d:02} {:02}:{:02}:{:02}", secs / 3600, secs % 3600 / 60, secs % 60)
}

#[derive(Clone, Copy)]
enum Align {
    Center,
    Right,
}

/// A tablewriter-style box table (multi-line cells, a separator between rows).
fn render_table(header: &[&str], align: &[Align], rows: &[Vec<String>]) -> String {
    let cols = header.len();
    let width = |s: &str| s.lines().map(|l| l.chars().count()).max().unwrap_or(0);
    let mut w: Vec<usize> = header.iter().map(|h| width(h)).collect();
    for r in rows {
        for (i, c) in r.iter().enumerate().take(cols) {
            w[i] = w[i].max(width(c));
        }
    }
    let line = |l: char, m: char, r: char| {
        let mut s = String::new();
        s.push(l);
        for (i, wi) in w.iter().enumerate() {
            s.push_str(&"─".repeat(wi + 2));
            s.push(if i + 1 == cols { r } else { m });
        }
        s.push('\n');
        s
    };
    let cell = |text: &str, wi: usize, a: Align| {
        let n = text.chars().count();
        let pad = wi - n;
        match a {
            Align::Right => format!(" {}{} ", " ".repeat(pad), text),
            Align::Center => {
                let left = pad / 2;
                format!(" {}{}{} ", " ".repeat(left), text, " ".repeat(pad - left))
            }
        }
    };
    let row = |cells: Vec<String>, aligns: &dyn Fn(usize) -> Align| {
        let h = cells.iter().map(|c| c.lines().count().max(1)).max().unwrap_or(1);
        let mut s = String::new();
        for li in 0..h {
            s.push('│');
            for (i, c) in cells.iter().enumerate() {
                let text = c.lines().nth(li).unwrap_or("");
                s.push_str(&cell(text, w[i], aligns(i)));
                s.push('│');
            }
            s.push('\n');
        }
        s
    };
    let mut out = line('┌', '┬', '┐');
    out.push_str(&row(header.iter().map(|h| h.to_string()).collect(), &|_| Align::Center));
    for r in rows {
        out.push_str(&line('├', '┼', '┤'));
        out.push_str(&row(r.clone(), &|i| align[i]));
    }
    out.push_str(&line('└', '┴', '┘'));
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn humanize() {
        assert_eq!(bytes(0), "0 B");
        assert_eq!(bytes(1000), "1.0 kB");
        assert_eq!(bytes(82_854_982), "83 MB");
        assert_eq!(comma(1_234_567), "1,234,567");
        assert_eq!(si(0.0), "0");
        assert_eq!(si(1500.0), "1.5 k");
        assert_eq!(fmt_utc(0), "1970-01-01 00:00:00");
        assert_eq!(fmt_utc(1_795_718_035), "2026-11-26 18:33:55");
        assert_eq!(base62(&[0, 61]), "z");
        assert_eq!(base62(&[1, 0]), "48");
    }
}
