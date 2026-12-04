mod agent;
mod bridge;
mod client;
mod gui;
mod ports;
mod proto;
mod record;
mod serial;
mod tray;
mod vport;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(name = "comr", version, about = "远程串口工具：把现场机串口通过局域网临时接管到开发机")]
struct Cli {
    #[command(subcommand)]
    cmd: Option<Cmd>,
}

#[derive(Subcommand)]
enum Cmd {
    /// 现场机侧：独占串口，对局域网提供 TCP 透传（含 JSONL 录流）
    Agent(agent::AgentArgs),
    /// 图形界面（不带参数双击 exe 也会直接进这里）
    Gui(gui::GuiArgs),
    /// 开发机侧：命令行远程连接 agent，交互收发
    Open(client::OpenArgs),
    /// 开发机侧：把远端串口桥到本地虚拟串口（com0com），供本地程序直接打开
    Bridge(bridge::BridgeArgs),
    /// 列出本机串口
    Ports,
}

fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("warn")),
        )
        .with_writer(std::io::stderr)
        .init();

    // winit（eframe 与托盘）要求事件循环跑在主线程，所以界面命令不进 async main，
    // 异步命令各自临时建 runtime，在同步上下文里建/析构。
    match Cli::parse().cmd {
        None => {
            hide_console_window();
            gui::run(gui::GuiArgs::default())
        }
        Some(Cmd::Agent(args)) => {
            if args.tray {
                tray::run(args)
            } else {
                runtime()?.block_on(run_agent_console(args))
            }
        }
        Some(Cmd::Gui(args)) => gui::run(args),
        Some(Cmd::Open(args)) => runtime()?.block_on(client::run(args)),
        Some(Cmd::Bridge(args)) => runtime()?.block_on(bridge::run(args)),
        Some(Cmd::Ports) => ports::list(),
    }
}

fn runtime() -> anyhow::Result<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .map_err(|e| anyhow::anyhow!("创建 tokio 运行时失败: {e}"))
}

async fn run_agent_console(args: agent::AgentArgs) -> anyhow::Result<()> {
    let token = agent::token_from_env(&args)?;
    let shared = std::sync::Arc::new(agent::AgentShared::new());
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = shutdown_tx.send(true);
    });
    agent::run(args, token, shared, shutdown_rx).await
}

/// 双击无参启动时把控制台窗口藏掉，只留 GUI。
#[cfg(windows)]
fn hide_console_window() {
    #[link(name = "kernel32")]
    extern "system" {
        fn GetConsoleWindow() -> isize;
    }
    #[link(name = "user32")]
    extern "system" {
        fn ShowWindow(hwnd: isize, cmd: i32) -> i32;
    }
    unsafe {
        let hwnd = GetConsoleWindow();
        if hwnd != 0 {
            ShowWindow(hwnd, 0);
        }
    }
}

#[cfg(not(windows))]
fn hide_console_window() {}
