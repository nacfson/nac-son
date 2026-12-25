mod shadow_ssh;

use std::net::SocketAddr;
use std::path::PathBuf;

use nacson_daemon::{DaemonConfig, DaemonHandle};
use nacson_proto::EnvironmentId;

const DEFAULT_LISTEN: &str = "127.0.0.1:3773";

#[derive(Debug, PartialEq, Eq)]
enum CliAction {
    Run {
        config: DaemonConfig,
        listen_addr: SocketAddr,
    },
    ShadowSshConfigCheck {
        ssh_dir: PathBuf,
    },
    Help,
    Version,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let action = match parse_cli_args(&args) {
        Ok(action) => action,
        Err(msg) => {
            eprintln!("nacsond: {msg}");
            std::process::exit(2);
        }
    };

    match action {
        CliAction::Help => {
            print_usage();
        }
        CliAction::Version => {
            println!("nacsond {}", env!("CARGO_PKG_VERSION"));
        }
        CliAction::ShadowSshConfigCheck { ssh_dir } => {
            let report = match shadow_ssh::run_shadow_ssh_config_check(&ssh_dir) {
                Ok(report) => report,
                Err(err) => {
                    eprintln!("nacsond: {err}");
                    std::process::exit(1);
                }
            };
            print!("{}", shadow_ssh::format_report(&report));
            if !report.diff_clusters.is_empty() {
                std::process::exit(1);
            }
        }
        CliAction::Run {
            config,
            listen_addr,
        } => {
            let runtime = match tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(err) => {
                    eprintln!("nacsond: failed to initialize runtime: {err}");
                    std::process::exit(1);
                }
            };
            if let Err(err) = runtime.block_on(run_daemon(config, listen_addr)) {
                eprintln!("nacsond: {err}");
                std::process::exit(1);
            }
        }
    }
}

async fn run_daemon(config: DaemonConfig, listen_addr: SocketAddr) -> Result<(), String> {
    let handle = DaemonHandle::start_on_addr(config, listen_addr.ip())
        .await
        .map_err(|err| err.to_string())?;
    let bound_addr = SocketAddr::new(listen_addr.ip(), handle.loopback_port());
    eprintln!(
        "nacsond listening on http://{bound_addr} and unix://{}",
        handle.socket_path().display()
    );
    wait_for_shutdown_signal().await;
    handle.shutdown().await;
    Ok(())
}

async fn wait_for_shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(ref mut s) = sigterm {
                    s.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn parse_cli_args(args: &[String]) -> Result<CliAction, String> {
    let mut state_dir: Option<PathBuf> = None;
    let mut socket_path: Option<PathBuf> = None;
    let mut listen_raw: Option<String> = None;
    let mut environment_id: Option<String> = None;
    let mut shadow_ssh_check = false;
    let mut ssh_dir: Option<PathBuf> = None;

    let mut i = 0;
    while i < args.len() {
        let arg = args[i].as_str();
        match arg {
            "-h" | "--help" => return Ok(CliAction::Help),
            "-V" | "--version" => return Ok(CliAction::Version),
            "--shadow-ssh-config-check" => {
                shadow_ssh_check = true;
            }
            "--ssh-dir" => {
                i += 1;
                ssh_dir = Some(PathBuf::from(next_value(args, i, "--ssh-dir")?));
            }
            "--state-dir" => {
                i += 1;
                state_dir = Some(PathBuf::from(next_value(args, i, "--state-dir")?));
            }
            "--socket-path" => {
                i += 1;
                socket_path = Some(PathBuf::from(next_value(args, i, "--socket-path")?));
            }
            "--listen" => {
                i += 1;
                listen_raw = Some(next_value(args, i, "--listen")?.to_owned());
            }
            "--environment-id" => {
                i += 1;
                environment_id = Some(next_value(args, i, "--environment-id")?.to_owned());
            }
            other => {
                return Err(format!("unknown argument: {other}"));
            }
        }
        i += 1;
    }

    if shadow_ssh_check {
        if state_dir.is_some()
            || socket_path.is_some()
            || listen_raw.is_some()
            || environment_id.is_some()
        {
            return Err(
                "--shadow-ssh-config-check cannot be combined with daemon server flags".to_owned(),
            );
        }
        let dir = match ssh_dir {
            Some(dir) => dir,
            None => default_ssh_dir()?,
        };
        return Ok(CliAction::ShadowSshConfigCheck { ssh_dir: dir });
    }
    if ssh_dir.is_some() {
        return Err("--ssh-dir requires --shadow-ssh-config-check".to_owned());
    }

    let listen_str = listen_raw.as_deref().unwrap_or(DEFAULT_LISTEN);
    let listen_addr: SocketAddr = listen_str
        .parse()
        .map_err(|err| format!("invalid --listen address {listen_str:?}: {err}"))?;
    if !listen_addr.ip().is_loopback() {
        return Err(format!(
            "refusing non-loopback --listen address: {listen_addr}"
        ));
    }

    let state_dir = state_dir.unwrap_or_else(default_state_dir);
    let socket_path = socket_path.unwrap_or_else(|| state_dir.join("nacsond.sock"));
    let environment_id = environment_id
        .map(EnvironmentId::from)
        .unwrap_or_else(EnvironmentId::local);

    Ok(CliAction::Run {
        config: DaemonConfig {
            state_dir,
            socket_path,
            loopback_port: listen_addr.port(),
            environment_id,
        },
        listen_addr,
    })
}

fn next_value<'a>(args: &'a [String], idx: usize, flag: &str) -> Result<&'a str, String> {
    args.get(idx)
        .map(String::as_str)
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn default_state_dir() -> PathBuf {
    if let Some(xdg) = std::env::var_os("XDG_STATE_HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(xdg).join("nacson");
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(home).join(".local/state/nacson");
    }
    PathBuf::from(".nacson-state")
}

fn default_ssh_dir() -> Result<PathBuf, String> {
    std::env::var_os("HOME")
        .filter(|v| !v.is_empty())
        .map(|home| PathBuf::from(home).join(".ssh"))
        .ok_or_else(|| "HOME environment variable is unset".to_owned())
}

fn print_usage() {
    println!(
        "Usage: nacsond [--state-dir <DIR>] [--socket-path <PATH>] [--listen <IP:PORT>] [--environment-id <ID>] | --shadow-ssh-config-check [--ssh-dir <DIR>]"
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_rejects_non_loopback_listen_address() {
        let args = vec!["--listen".into(), "0.0.0.0:3773".into()];
        let err = parse_cli_args(&args).unwrap_err();
        assert!(err.contains("non-loopback"), "unexpected error: {err}");
    }

    #[test]
    fn cli_parses_shadow_ssh_config_check_and_rejects_mixed_flags() {
        let args = vec![
            "--shadow-ssh-config-check".into(),
            "--ssh-dir".into(),
            "/tmp/fake-ssh".into(),
        ];
        assert_eq!(
            parse_cli_args(&args).unwrap(),
            CliAction::ShadowSshConfigCheck {
                ssh_dir: PathBuf::from("/tmp/fake-ssh"),
            }
        );
        let mixed = vec![
            "--shadow-ssh-config-check".into(),
            "--listen".into(),
            "127.0.0.1:3773".into(),
        ];
        assert!(parse_cli_args(&mixed).is_err());
        let orphan_dir = vec!["--ssh-dir".into(), "/tmp/fake-ssh".into()];
        assert!(parse_cli_args(&orphan_dir).is_err());
    }

    #[test]
    fn cli_parses_loopback_listen_and_explicit_paths() {
        let args = vec![
            "--state-dir".into(),
            "/tmp/ns".into(),
            "--socket-path".into(),
            "/tmp/ns/custom.sock".into(),
            "--listen".into(),
            "127.0.0.1:4100".into(),
            "--environment-id".into(),
            "zotDebian".into(),
        ];
        match parse_cli_args(&args).unwrap() {
            CliAction::Run {
                config,
                listen_addr,
            } => {
                assert_eq!(config.state_dir, PathBuf::from("/tmp/ns"));
                assert_eq!(config.socket_path, PathBuf::from("/tmp/ns/custom.sock"));
                assert_eq!(config.loopback_port, 4100);
                assert_eq!(config.environment_id, EnvironmentId::from("zotDebian"));
                assert_eq!(listen_addr, "127.0.0.1:4100".parse().unwrap());
            }
            other => panic!("expected Run, got {other:?}"),
        }
    }
}
