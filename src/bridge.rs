use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{bail, Context};
use clap::Args;
use tokio::sync::{broadcast, mpsc, watch};

use crate::agent::Stats;
use crate::client::{self, Connection};
use crate::proto::{self, ErrorMsg};
use crate::record::Note;
use crate::serial::{self, Settings};

#[derive(Args, Clone)]
pub struct BridgeArgs {
    /// 本地串口@远端地址：CNCA0@192.168.1.10:7001（加 --auto-vport 时只写远端地址）
    pub target: String,
    /// 本地虚拟串口参数（需与远端设备一致）
    #[arg(long, default_value_t = 9600)]
    pub baud: u32,
    #[arg(long, default_value_t = 8)]
    pub data_bits: u8,
    #[arg(long, default_value = "none")]
    pub parity: String,
    #[arg(long, default_value = "1")]
    pub stop_bits: String,
    #[arg(long, default_value = "none")]
    pub flow: String,
    /// 从该环境变量读取访问 token
    #[arg(long, default_value = "COMR_TOKEN")]
    pub token_env: String,
    /// 不打印周期统计
    #[arg(long)]
    pub quiet: bool,
    /// 自动使用/创建一对虚拟 COM 口（com0com），此时目标只写远端地址
    #[arg(long)]
    pub auto_vport: bool,
    /// 配合 --auto-vport 指定本机程序要用的口名（如 COM30）；缺省自动
    #[arg(long)]
    pub vport_name: Option<String>,
    /// 退出时删除本次自动创建的端口对（复用的不删）
    #[arg(long)]
    pub vport_remove: bool,
}

/// CLI 与 GUI 共享的桥接运行状态。
#[derive(Default)]
pub struct BridgeShared {
    pub stats: Arc<Stats>,
    pub alive: Arc<AtomicBool>,
    pub connected: AtomicBool,
    pub finished: AtomicBool,
    pub remote: Mutex<Option<String>>,
    pub last_error: Mutex<Option<String>>,
    pub user_port: Mutex<Option<String>>,
}

impl BridgeShared {
    pub fn new() -> Self {
        Self {
            stats: Arc::new(Stats::default()),
            alive: Arc::new(AtomicBool::new(true)),
            ..Default::default()
        }
    }

    pub fn set_error(&self, msg: String) {
        if let Ok(mut g) = self.last_error.lock() {
            *g = Some(msg);
        }
    }

    pub fn error_string(&self) -> Option<String> {
        self.last_error.lock().ok().and_then(|g| g.clone())
    }

    pub fn remote_string(&self) -> Option<String> {
        self.remote.lock().ok().and_then(|g| g.clone())
    }
}

pub async fn run(args: BridgeArgs) -> anyhow::Result<()> {
    // 自动虚拟口：target 只写远端地址，本地口由 com0com 现场分配
    let mut vport = None;
    let (local, remote) = if args.auto_vport {
        let remote = args
            .target
            .rsplit_once('@')
            .map(|(_, r)| r)
            .unwrap_or(&args.target)
            .trim()
            .to_string();
        if remote.is_empty() {
            bail!("--auto-vport 模式需要远端地址，如：comr bridge --auto-vport 192.168.1.10:7001");
        }
        let vp = crate::vport::ensure_pair(args.vport_name.as_deref())?;
        let (l, r) = (vp.bridge_port.clone(), remote);
        vport = Some(vp);
        (l, r)
    } else {
        split_target(&args.target)?
    };
    let token = std::env::var(&args.token_env)
        .with_context(|| format!("环境变量 {} 未设置（访问口令）", args.token_env))?
        .trim()
        .to_string();
    if token.is_empty() {
        bail!("环境变量 {} 为空", args.token_env);
    }
    let settings = Settings::from_parts(
        args.baud,
        args.data_bits,
        &args.parity,
        &args.stop_bits,
        &args.flow,
    )?;

    if let Some(vp) = &vport {
        println!(
            "虚拟口（com0com）：comr 桥接 {} ←→ 本地程序打开 {}",
            vp.bridge_port, vp.user_port
        );
        if vp.created && !vp.dev_id.is_empty() {
            println!("本次新建端口对（{}），退出后如需清理请加 --vport-remove", vp.dev_id);
        }
    }
    println!("本地串口 {local} {} ↔ 远端 {remote}", settings.describe());
    println!("把本地程序指向配对的另一端即可（com0com 一对口的两端不能同时打开）。");

    let shared = Arc::new(BridgeShared::new());
    if let Some(vp) = &vport {
        if let Ok(mut g) = shared.user_port.lock() {
            *g = Some(vp.user_port.clone());
        }
    }
    let (stop_tx, stop_rx) = watch::channel(false);
    tokio::spawn(async move {
        let _ = tokio::signal::ctrl_c().await;
        let _ = stop_tx.send(true);
    });

    let result = run_instance(
        local,
        settings,
        remote,
        token,
        shared.clone(),
        stop_rx,
        !args.quiet,
    )
    .await;

    let stats = &shared.stats;
    println!(
        "已停止。本地 收 {} B ({} 块) / 发 {} B ({} 块) / 丢 {} B",
        stats.rx_bytes.load(Ordering::Relaxed),
        stats.rx_chunks.load(Ordering::Relaxed),
        stats.tx_bytes.load(Ordering::Relaxed),
        stats.tx_chunks.load(Ordering::Relaxed),
        stats.tx_dropped.load(Ordering::Relaxed)
    );
    if args.vport_remove {
        if let Some(vp) = &vport {
            if vp.created && !vp.dev_id.is_empty() {
                match crate::vport::remove_pair(&vp.dev_id) {
                    Ok(()) => println!("已删除本次创建的虚拟口对 {}", vp.dev_id),
                    Err(e) => println!("删除虚拟口对 {} 失败：{e:#}", vp.dev_id),
                }
            }
        }
    }
    result
}

/// 打开本地串口 + 连接远端 agent，然后双向透传，直到任一侧断开或收到 shutdown。
pub async fn run_instance(
    local: String,
    settings: Settings,
    remote: String,
    token: String,
    shared: Arc<BridgeShared>,
    shutdown: watch::Receiver<bool>,
    log: bool,
) -> anyhow::Result<()> {
    let result = run_inner(local, settings, remote, token, shared.clone(), shutdown, log).await;
    shared.connected.store(false, Ordering::Relaxed);
    if let Err(e) = &result {
        shared.set_error(format!("{e:#}"));
        shared.alive.store(false, Ordering::Relaxed);
    }
    shared.finished.store(true, Ordering::Relaxed);
    result
}

async fn run_inner(
    local: String,
    settings: Settings,
    remote: String,
    token: String,
    shared: Arc<BridgeShared>,
    shutdown: watch::Receiver<bool>,
    log: bool,
) -> anyhow::Result<()> {
    let port = serial::open_exclusive(&local, &settings).with_context(|| {
        format!(
            "本地串口 {local} 打开失败。\n\
             提示：本地口应是 com0com 创建的虚拟串口（如 CNCA0），与之配对的 CNCB0 留给本地程序；\n\
             若还没装 com0com，请先安装并确认端口名（comr ports 可列出）。"
        )
    })?;
    let conn = client::connect(&remote, &token).await?;
    if log {
        println!(
            "已连接远端串口 {} @ {}{}{}, 流控 {}",
            conn.hello.port, conn.hello.baud, conn.hello.data_bits, conn.hello.parity, conn.hello.flow
        );
    }
    if let Ok(mut g) = shared.remote.lock() {
        *g = Some(format!("{} @ {}", conn.hello.port, settings.describe()));
    }
    shared.connected.store(true, Ordering::Relaxed);
    pump(port, conn, local, shared, shutdown, log).await
}

async fn pump(
    port: Box<dyn serialport::SerialPort>,
    conn: Connection,
    local: String,
    shared: Arc<BridgeShared>,
    mut shutdown: watch::Receiver<bool>,
    log: bool,
) -> anyhow::Result<()> {
    let Connection { rd, wr, hello: _ } = conn;

    let (rx_evt, _) = broadcast::channel::<Vec<u8>>(4096);
    let (write_tx, write_rx) = mpsc::channel::<Vec<u8>>(4096);
    let (note_tx, mut note_rx) = mpsc::unbounded_channel::<Note>();
    serial::spawn_serial_thread(
        port,
        rx_evt.clone(),
        write_rx,
        shared.stats.clone(),
        shared.alive.clone(),
        note_tx,
    );

    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<proto::FrameItem>();
    proto::spawn_reader(rd, frame_tx);
    let (net_tx, net_rx) = mpsc::channel::<(u8, Vec<u8>)>(4096);
    let writer = proto::spawn_writer(wr, net_rx);

    let mut rx_sub = rx_evt.subscribe();
    let mut tick = tokio::time::interval(Duration::from_secs(10));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let result = loop {
        tokio::select! {
            _ = wait_shutdown(&mut shutdown) => {
                if log {
                    println!("收到退出信号");
                }
                break Ok(());
            }
            item = frame_rx.recv() => {
                match item {
                    Some(Ok(Some(frame))) => match frame.kind {
                        proto::KIND_DATA => {
                            if frame.payload.is_empty() {
                                continue;
                            }
                            if write_tx.send(frame.payload).await.is_err() {
                                break Err(anyhow::anyhow!("串口写队列已关闭"));
                            }
                        }
                        proto::KIND_ERROR => {
                            let err: ErrorMsg = serde_json::from_slice(&frame.payload)
                                .unwrap_or_else(|_| ErrorMsg {
                                    code: "UNKNOWN".to_string(),
                                    message: String::from_utf8_lossy(&frame.payload).into_owned(),
                                });
                            break Err(anyhow::anyhow!("远端错误：[{}] {}", err.code, err.message));
                        }
                        _ => {}
                    },
                    Some(Ok(None)) | None => break Err(anyhow::anyhow!("远端已断开")),
                    Some(Err(e)) => break Err(e),
                }
            }
            received = rx_sub.recv() => {
                match received {
                    Ok(chunk) => {
                        if net_tx.send((proto::KIND_DATA, chunk)).await.is_err() {
                            break Err(anyhow::anyhow!("网络写队列已关闭"));
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!("本地上行滞后，丢弃 {n} 块");
                    }
                    Err(broadcast::error::RecvError::Closed) => break Err(anyhow::anyhow!("串口线程已退出")),
                }
            }
            Some(note) = note_rx.recv() => {
                if note.event == "serial_error" {
                    break Err(anyhow::anyhow!(
                        "本地串口出错：{}",
                        note.detail.unwrap_or_else(|| "未知原因".to_string())
                    ));
                }
            }
            _ = tick.tick(), if log => {
                let s = &shared.stats;
                println!(
                    "[{local}] 收 {} B / 发 {} B",
                    s.rx_bytes.load(Ordering::Relaxed),
                    s.tx_bytes.load(Ordering::Relaxed)
                );
            }
        }
    };

    drop(net_tx);
    let _ = tokio::time::timeout(Duration::from_secs(1), writer).await;
    result
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

fn split_target(target: &str) -> anyhow::Result<(String, String)> {
    let (local, remote) = target.split_once('@').with_context(|| {
        format!("目标格式应为 本地串口@远端地址，如 CNCA0@192.168.1.10:7001（收到 {target}）")
    })?;
    let local = local.trim().to_string();
    let remote = remote.trim().to_string();
    if local.is_empty() || remote.is_empty() {
        bail!("目标格式应为 本地串口@远端地址，如 CNCA0@192.168.1.10:7001");
    }
    Ok((local, remote))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_target_ok() {
        let (l, r) = split_target("CNCA0@127.0.0.1:7001").unwrap();
        assert_eq!(l, "CNCA0");
        assert_eq!(r, "127.0.0.1:7001");
    }

    #[test]
    fn split_target_bad() {
        assert!(split_target("127.0.0.1:7001").is_err());
        assert!(split_target("@127.0.0.1:7001").is_err());
        assert!(split_target("CNCA0@").is_err());
    }
}
