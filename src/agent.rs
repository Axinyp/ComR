use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use chrono::Local;
use clap::Args;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{broadcast, mpsc, watch};

use crate::proto::{self, ErrorMsg, HelloOk, Stat};
use crate::record::{self, Note, Recorder};
use crate::serial::{self, Settings};

#[derive(Args, Clone)]
pub struct AgentArgs {
    /// 串口名，如 COM3
    #[arg(long)]
    pub port: String,
    /// 波特率
    #[arg(long, default_value_t = 9600)]
    pub baud: u32,
    /// 数据位：5/6/7/8
    #[arg(long, default_value_t = 8)]
    pub data_bits: u8,
    /// 校验位：none/odd/even
    #[arg(long, default_value = "none")]
    pub parity: String,
    /// 停止位：1/2
    #[arg(long, default_value = "1")]
    pub stop_bits: String,
    /// 流控：none/hardware/software
    #[arg(long, default_value = "none")]
    pub flow: String,
    /// 监听地址
    #[arg(long, default_value = "0.0.0.0:7001")]
    pub bind: String,
    /// 从该环境变量读取访问 token
    #[arg(long, default_value = "COMR_TOKEN")]
    pub token_env: String,
    /// 录流文件（默认 ./comr-<串口>-<时间>.jsonl）
    #[arg(long)]
    pub record: Option<PathBuf>,
    /// 关闭录流
    #[arg(long)]
    pub no_record: bool,
    /// Windows 托盘模式：无控制台界面，靠托盘图标菜单退出
    #[arg(long)]
    pub tray: bool,
}

#[derive(Default)]
pub struct Stats {
    pub rx_bytes: AtomicU64,
    pub tx_bytes: AtomicU64,
    pub rx_chunks: AtomicU64,
    pub tx_chunks: AtomicU64,
    /// 对端长时间不读取而被丢弃的字节数
    pub tx_dropped: AtomicU64,
}

/// 托盘界面与 agent 主循环共享的运行状态。
#[derive(Default)]
pub struct AgentShared {
    pub stats: Arc<Stats>,
    pub serial_alive: Arc<AtomicBool>,
    pub busy: Arc<AtomicBool>,
    pub started: Mutex<Option<Instant>>,
    pub finished: AtomicBool,
    pub peer: Mutex<Option<String>>,
    pub record_file: Mutex<Option<String>>,
    pub adapter: Mutex<Option<String>>,
    pub last_error: Mutex<Option<String>>,
}

impl AgentShared {
    pub fn new() -> Self {
        Self {
            stats: Arc::new(Stats::default()),
            serial_alive: Arc::new(AtomicBool::new(true)),
            busy: Arc::new(AtomicBool::new(false)),
            ..Default::default()
        }
    }

    pub fn set_last_error(&self, msg: Option<String>) {
        if let Ok(mut guard) = self.last_error.lock() {
            *guard = msg;
        }
    }

    pub fn last_error_string(&self) -> Option<String> {
        self.last_error.lock().ok().and_then(|g| g.clone())
    }

    pub fn record_string(&self) -> Option<String> {
        self.record_file.lock().ok().and_then(|g| g.clone())
    }

    pub fn peer_string(&self) -> Option<String> {
        self.peer.lock().ok().and_then(|g| g.clone())
    }

    pub fn uptime(&self) -> Option<Duration> {
        self.started
            .lock()
            .ok()
            .and_then(|g| *g)
            .map(|t| t.elapsed())
    }
}

/// 从 `--token-env` 指定的环境变量取口令（不落盘）。
pub fn token_from_env(args: &AgentArgs) -> anyhow::Result<String> {
    let token = std::env::var(&args.token_env).with_context(|| {
        format!(
            "环境变量 {} 未设置（串口访问口令）。示例：set {}=你的口令",
            args.token_env, args.token_env
        )
    })?;
    if token.trim().is_empty() {
        anyhow::bail!("环境变量 {} 为空", args.token_env);
    }
    Ok(token.trim().to_string())
}

#[derive(Clone)]
struct SessionCtx {
    token: Arc<str>,
    hello_ok: Arc<HelloOk>,
    rx_evt: broadcast::Sender<Vec<u8>>,
    tx_evt: broadcast::Sender<Vec<u8>>,
    write_queue: mpsc::Sender<Vec<u8>>,
    shared: Arc<AgentShared>,
    notes: mpsc::UnboundedSender<Note>,
    started: Instant,
}

pub async fn run(
    args: AgentArgs,
    token: String,
    shared: Arc<AgentShared>,
    mut shutdown: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    let token: Arc<str> = {
        let trimmed = token.trim().to_string();
        if trimmed.is_empty() {
            anyhow::bail!("token 不能为空");
        }
        trimmed.into()
    };

    let settings = Settings::from_args(&args)?;
    let serial_port = serial::open_exclusive(&args.port, &settings)?;
    let adapter = serial::adapter_desc(&args.port);
    if let Ok(mut guard) = shared.adapter.lock() {
        *guard = adapter.clone();
    }
    let started_at = Local::now();
    let started = Instant::now();
    if let Ok(mut guard) = shared.started.lock() {
        *guard = Some(started);
    }

    let record_path = if args.no_record {
        None
    } else {
        Some(
            args.record
                .clone()
                .unwrap_or_else(|| record::default_path(&args.port, &started_at)),
        )
    };
    let hello_ok = Arc::new(HelloOk {
        port: args.port.clone(),
        baud: settings.baud,
        data_bits: settings.data_bits,
        parity: settings.parity.clone(),
        stop_bits: settings.stop_bits.clone(),
        flow: settings.flow.clone(),
        adapter: adapter.clone(),
        agent_version: env!("CARGO_PKG_VERSION").to_string(),
        started_at: started_at.to_rfc3339(),
        record_file: record_path.as_ref().map(|p| p.display().to_string()),
    });

    let (rx_evt, _) = broadcast::channel::<Vec<u8>>(4096);
    let (tx_evt, _) = broadcast::channel::<Vec<u8>>(4096);
    let (write_tx, write_rx) = mpsc::channel::<Vec<u8>>(4096);
    let (note_tx, note_rx) = mpsc::unbounded_channel::<Note>();

    if let Some(path) = &record_path {
        let recorder = Recorder::create(
            path,
            &args.port,
            &settings,
            adapter.as_deref(),
            &started_at,
            env!("CARGO_PKG_VERSION"),
            &args.bind,
        )?;
        let absolute = std::fs::canonicalize(path).unwrap_or_else(|_| path.clone());
        if let Ok(mut guard) = shared.record_file.lock() {
            *guard = Some(absolute.display().to_string());
        }
        tokio::spawn(recorder_task(
            recorder,
            rx_evt.clone(),
            tx_evt.clone(),
            note_rx,
        ));
    }

    serial::spawn_serial_thread(
        serial_port,
        rx_evt.clone(),
        write_rx,
        shared.stats.clone(),
        shared.serial_alive.clone(),
        note_tx.clone(),
    );

    let listener = TcpListener::bind(&args.bind)
        .await
        .with_context(|| format!("监听 {} 失败（端口被占用或地址不可用？）", args.bind))?;

    println!("串口已接管: {} @ {}", args.port, settings.describe());
    if let Some(adapter) = &adapter {
        println!("适配器: {adapter}");
    }
    println!("监听: {}", args.bind);
    if let Some(path) = &record_path {
        println!("录流: {}", path.display());
    }
    let bind_addr = args.bind.rsplit(':').next().unwrap_or(&args.bind);
    println!(
        "开发机连接: comr open {}@<本机IP>:{}   （token 放在 {} 环境变量）",
        args.port, bind_addr, args.token_env
    );
    println!("提示: 首次运行需在 Windows 防火墙放行入站 TCP；调试结束用 Ctrl+C 退出并释放串口。");

    let ctx = SessionCtx {
        token,
        hello_ok,
        rx_evt,
        tx_evt,
        write_queue: write_tx,
        shared,
        notes: note_tx,
        started,
    };

    loop {
        tokio::select! {
            _ = wait_shutdown(&mut shutdown) => {
                println!("收到退出信号，退出并释放串口");
                break;
            }
            accepted = listener.accept() => {
                let (stream, peer) = accepted.context("accept 失败")?;
                if ctx.shared.busy.swap(true, Ordering::SeqCst) {
                    tokio::spawn(reject_busy(stream));
                } else {
                    tokio::spawn(handle_session(stream, peer, ctx.clone()));
                }
            }
        }
    }
    Ok(())
}

async fn wait_shutdown(rx: &mut watch::Receiver<bool>) {
    while !*rx.borrow() {
        if rx.changed().await.is_err() {
            return;
        }
    }
}

async fn reject_busy(mut stream: TcpStream) {
    // 先读掉客户端的 HELLO：带着未读数据直接关连接会触发 RST，
    // 客户端就收不到下面的 ERROR 帧，只能看到原始 OS 错误。
    let _ = tokio::time::timeout(Duration::from_secs(5), proto::read_frame(&mut stream)).await;
    let msg = serde_json::to_vec(&ErrorMsg {
        code: "BUSY".to_string(),
        message: "已有客户端占用该串口".to_string(),
    })
    .unwrap_or_default();
    if proto::write_frame(&mut stream, proto::KIND_ERROR, &msg)
        .await
        .is_ok()
    {
        let _ = stream.shutdown().await;
        let mut buf = [0u8; 256];
        let _ = tokio::time::timeout(Duration::from_secs(1), async {
            while let Ok(n) = stream.read(&mut buf).await {
                if n == 0 {
                    break;
                }
            }
        })
        .await;
    }
}

async fn handle_session(stream: TcpStream, peer: SocketAddr, ctx: SessionCtx) {
    let result = session(stream, peer, &ctx).await;
    ctx.shared.busy.store(false, Ordering::SeqCst);
    if let Ok(mut guard) = ctx.shared.peer.lock() {
        *guard = None;
    }
    let _ = ctx
        .notes
        .send(Note::new("client_disconnected", Some(peer.to_string())));
    match result {
        Ok(()) => println!("[{}] 客户端断开: {peer}", Local::now().format("%H:%M:%S")),
        Err(e) => println!(
            "[{}] 客户端断开: {peer}（{e}）",
            Local::now().format("%H:%M:%S")
        ),
    }
}

async fn session(mut stream: TcpStream, peer: SocketAddr, ctx: &SessionCtx) -> anyhow::Result<()> {
    stream.set_nodelay(true).ok();

    let hello = tokio::time::timeout(Duration::from_secs(10), proto::read_frame(&mut stream))
        .await
        .map_err(|_| anyhow::anyhow!("等待 HELLO 超时"))?
        .context("读取 HELLO 失败")?
        .context("客户端未发送 HELLO 就断开")?;
    if hello.kind != proto::KIND_HELLO {
        anyhow::bail!("首帧必须是 HELLO");
    }
    if !ct_eq(&hello.payload, ctx.token.as_bytes()) {
        let msg = serde_json::to_vec(&ErrorMsg {
            code: "AUTH_FAILED".to_string(),
            message: "token 不正确".to_string(),
        })?;
        let _ = proto::write_frame(&mut stream, proto::KIND_ERROR, &msg).await;
        anyhow::bail!("鉴权失败");
    }
    let ok = serde_json::to_vec(&*ctx.hello_ok)?;
    proto::write_frame(&mut stream, proto::KIND_HELLO_OK, &ok).await?;

    println!("[{}] 客户端已连接: {peer}", Local::now().format("%H:%M:%S"));
    if let Ok(mut guard) = ctx.shared.peer.lock() {
        *guard = Some(peer.to_string());
    }
    let _ = ctx
        .notes
        .send(Note::new("client_connected", Some(peer.to_string())));

    let (rd, wr) = stream.into_split();
    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<proto::FrameItem>();
    proto::spawn_reader(rd, frame_tx);
    let (net_tx, net_rx) = mpsc::channel::<(u8, Vec<u8>)>(4096);
    let writer = proto::spawn_writer(wr, net_rx);

    let mut rx_sub = ctx.rx_evt.subscribe();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let result = loop {
        if !ctx.shared.serial_alive.load(Ordering::Relaxed) {
            let msg = serde_json::to_vec(&ErrorMsg {
                code: "SERIAL_LOST".to_string(),
                message: "串口线程已退出，检查硬件/驱动后重启 agent".to_string(),
            })?;
            let _ = net_tx.send((proto::KIND_ERROR, msg)).await;
            break Err(anyhow::anyhow!("串口线程已退出"));
        }
        tokio::select! {
            item = frame_rx.recv() => {
                match item {
                    Some(Ok(Some(frame))) => match frame.kind {
                        proto::KIND_DATA => {
                            if frame.payload.is_empty() {
                                continue;
                            }
                            if ctx.write_queue.send(frame.payload.clone()).await.is_err() {
                                break Err(anyhow::anyhow!("串口写队列已关闭"));
                            }
                            let _ = ctx.tx_evt.send(frame.payload);
                        }
                        proto::KIND_PING => {
                            if net_tx.send((proto::KIND_PONG, frame.payload)).await.is_err() {
                                break Err(anyhow::anyhow!("网络写队列已关闭"));
                            }
                        }
                        _ => {}
                    },
                    Some(Ok(None)) | None => break Ok(()),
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
                        tracing::warn!("客户端接收滞后，丢弃 {n} 块");
                    }
                    Err(broadcast::error::RecvError::Closed) => break Ok(()),
                }
            }
            _ = tick.tick() => {
                let stat = Stat {
                    rx_bytes: ctx.shared.stats.rx_bytes.load(Ordering::Relaxed),
                    tx_bytes: ctx.shared.stats.tx_bytes.load(Ordering::Relaxed),
                    rx_chunks: ctx.shared.stats.rx_chunks.load(Ordering::Relaxed),
                    tx_chunks: ctx.shared.stats.tx_chunks.load(Ordering::Relaxed),
                    uptime_ms: ctx.started.elapsed().as_millis() as u64,
                };
                let payload = serde_json::to_vec(&stat)?;
                if net_tx.send((proto::KIND_STAT, payload)).await.is_err() {
                    break Err(anyhow::anyhow!("网络写队列已关闭"));
                }
            }
        }
    };

    drop(net_tx);
    let _ = tokio::time::timeout(Duration::from_secs(1), writer).await;
    result
}

async fn recorder_task(
    mut recorder: Recorder,
    rx_evt: broadcast::Sender<Vec<u8>>,
    tx_evt: broadcast::Sender<Vec<u8>>,
    mut notes: mpsc::UnboundedReceiver<Note>,
) {
    let mut rx_sub = rx_evt.subscribe();
    let mut tx_sub = tx_evt.subscribe();
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    loop {
        tokio::select! {
            received = rx_sub.recv() => match received {
                Ok(chunk) => recorder.data("rx", &chunk),
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    recorder.note(&Note::new("recorder_lag", Some(format!("丢弃 {n} 块"))));
                }
                Err(_) => break,
            },
            received = tx_sub.recv() => match received {
                Ok(chunk) => recorder.data("tx", &chunk),
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    recorder.note(&Note::new("recorder_lag", Some(format!("丢弃 {n} 块"))));
                }
                Err(_) => break,
            },
            Some(note) = notes.recv() => recorder.note(&note),
            _ = tick.tick() => recorder.flush(),
        }
    }
}

fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_compare() {
        assert!(ct_eq(b"abc123", b"abc123"));
        assert!(!ct_eq(b"abc123", b"abc124"));
        assert!(!ct_eq(b"abc", b"abcd"));
    }
}
