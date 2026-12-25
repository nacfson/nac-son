use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::Arc;
use std::time::Duration;

use gpui::{
    App, AppContext, Bounds, QuitMode, TitlebarOptions, WindowBounds, WindowOptions, px, size,
};
use nacson_gpui::client::LocalDaemonClient;
use nacson_gpui::timeline::UiNotice;
use nacson_gpui::workspace::{
    CliAction, WorkspaceState, WorkspaceView, current_platform_backend_warning, format_cli_help,
    format_cli_version, parse_cli_args,
};

fn resolve_nacsond_binary() -> PathBuf {
    if let Ok(exe) = std::env::current_exe()
        && let Some(dir) = exe.parent()
    {
        let sibling = dir.join("nacsond");
        if sibling.is_file() {
            return sibling;
        }
    }
    PathBuf::from("nacsond")
}

fn try_autostart_local_daemon(socket_path: &Path, ephemeral_loopback_port: bool) -> bool {
    let Some(state_dir) = socket_path.parent().filter(|p| !p.as_os_str().is_empty()) else {
        return false;
    };
    let _ = std::fs::create_dir_all(state_dir);
    let mut cmd = Command::new(resolve_nacsond_binary());
    cmd.arg("--state-dir")
        .arg(state_dir)
        .arg("--socket-path")
        .arg(socket_path);
    if ephemeral_loopback_port {
        cmd.arg("--listen").arg("127.0.0.1:0");
    }
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .is_ok()
}

async fn connect_or_autostart_daemon(
    socket_path: PathBuf,
) -> (Arc<LocalDaemonClient>, Option<UiNotice>) {
    if let Ok(Ok(client)) = tokio::time::timeout(
        Duration::from_millis(250),
        LocalDaemonClient::connect(socket_path.clone()),
    )
    .await
    {
        return (client, None);
    }

    for ephemeral in [false, true] {
        if try_autostart_local_daemon(&socket_path, ephemeral) {
            for _ in 0..8 {
                tokio::time::sleep(Duration::from_millis(100)).await;
                if let Ok(Ok(client)) = tokio::time::timeout(
                    Duration::from_millis(150),
                    LocalDaemonClient::connect(socket_path.clone()),
                )
                .await
                {
                    return (client, None);
                }
            }
        }
    }

    (
        LocalDaemonClient::connect_retrying(socket_path.clone()),
        Some(UiNotice::warning(format!(
            "Daemon socket {} unavailable; start nacsond to go online.",
            socket_path.display()
        ))),
    )
}

fn main() -> ExitCode {
    let action = match parse_cli_args(std::env::args().skip(1)) {
        Ok(action) => action,
        Err(message) => {
            eprintln!("{message}");
            return ExitCode::from(2);
        }
    };

    let config = match action {
        CliAction::Help => {
            println!("{}", format_cli_help());
            return ExitCode::SUCCESS;
        }
        CliAction::Version => {
            println!("{}", format_cli_version());
            return ExitCode::SUCCESS;
        }
        CliAction::Run(config) => config,
    };

    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(err) => {
            eprintln!("failed to start Tokio runtime: {err}");
            return ExitCode::FAILURE;
        }
    };
    let rt_handle = runtime.handle().clone();

    let socket_path = config.socket_path.clone();
    let (client, initial_notice) = runtime.block_on(connect_or_autostart_daemon(socket_path));

    let initial_state = WorkspaceState::from_cli(&config);
    let client_for_shutdown = Arc::clone(&client);

    if let Some(warning) = current_platform_backend_warning() {
        eprintln!("{warning}");
    }

    gpui_platform::application()
        .with_quit_mode(QuitMode::LastWindowClosed)
        .run(move |cx: &mut App| {
            let bounds = Bounds::centered(None, size(px(1440.0), px(900.0)), cx);
            let options = WindowOptions {
                window_bounds: Some(WindowBounds::Windowed(bounds)),
                titlebar: Some(TitlebarOptions {
                    title: Some("nac-son".into()),
                    appears_transparent: false,
                    traffic_light_position: None,
                }),
                ..Default::default()
            };

            let opening = cx.open_window(options, move |window, cx| {
                let entity = cx.new(|cx| {
                    WorkspaceView::new(
                        Arc::clone(&client),
                        initial_state,
                        Some(rt_handle),
                        initial_notice,
                        cx,
                    )
                });
                let focus_handle = gpui::Focusable::focus_handle(entity.read(cx), cx);
                window.focus(&focus_handle, cx);
                let weak = entity.downgrade();
                cx.on_window_closed(move |cx, window_id| {
                    let _ = weak.update(cx, |view, cx| {
                        view.on_window_closed(window_id, cx);
                    });
                })
                .detach();
                entity
            });

            cx.spawn(async move |cx| {
                if let Err(err) = opening.await {
                    eprintln!("failed to open primary nac-son window: {err}");
                    cx.update(|cx| cx.quit());
                }
            })
            .detach();
        });

    client_for_shutdown.shutdown();
    drop(runtime);
    ExitCode::SUCCESS
}
