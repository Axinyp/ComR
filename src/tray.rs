use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::Context;
use tray_icon::menu::{IsMenuItem, Menu, MenuEvent, MenuItem};
use tray_icon::{Icon, TrayIcon, TrayIconBuilder};
use winit::application::ApplicationHandler;
use winit::event_loop::{ActiveEventLoop, ControlFlow, EventLoop};

use crate::agent::{self, AgentArgs, AgentShared};

pub fn run(args: AgentArgs) -> anyhow::Result<()> {
    let shared = Arc::new(AgentShared::new());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .context("创建 tokio 运行时失败")?;
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let token = agent::token_from_env(&args)?;

    let agent_shared = shared.clone();
    runtime.spawn(async move {
        if let Err(e) = agent::run(args, token, agent_shared.clone(), shutdown_rx).await {
            let msg = format!("{e:#}");
            eprintln!("agent 退出：{msg}");
            agent_shared.set_last_error(Some(msg));
        }
        agent_shared.finished.store(true, Ordering::Relaxed);
    });

    let mut app = TrayApp {
        shared,
        shutdown_tx,
        _runtime: runtime,
        tray: None,
        status_item: None,
        record_item: None,
        error_item: None,
        next_refresh: Instant::now(),
        last_state: u8::MAX,
        last_tooltip: String::new(),
    };
    let event_loop = EventLoop::new().map_err(|e| anyhow::anyhow!("创建事件循环失败: {e}"))?;
    event_loop.set_control_flow(ControlFlow::Wait);
    event_loop
        .run_app(&mut app)
        .map_err(|e| anyhow::anyhow!("事件循环异常: {e}"))?;
    Ok(())
}

struct TrayApp {
    shared: Arc<AgentShared>,
    shutdown_tx: tokio::sync::watch::Sender<bool>,
    _runtime: tokio::runtime::Runtime,
    tray: Option<TrayIcon>,
    status_item: Option<MenuItem>,
    record_item: Option<MenuItem>,
    error_item: Option<MenuItem>,
    next_refresh: Instant,
    last_state: u8,
    last_tooltip: String,
}

impl TrayApp {
    fn build_tray(&mut self) -> anyhow::Result<()> {
        if self.tray.is_some() {
            return Ok(());
        }
        let status = MenuItem::with_id("status", "状态：启动中", false, None);
        let record = MenuItem::with_id("record", "录流：-", false, None);
        let error = MenuItem::with_id("error", "错误：-", false, None);
        let open_dir = MenuItem::with_id("open_dir", "打开录流文件夹", true, None);
        let quit = MenuItem::with_id("quit", "退出", true, None);
        let menu = Menu::with_items(&[
            &status as &dyn IsMenuItem,
            &record,
            &error,
            &open_dir,
            &quit,
        ])
        .context("创建托盘菜单失败")?;

        let tray = TrayIconBuilder::new()
            .with_menu(Box::new(menu))
            .with_icon(state_icon(0))
            .with_tooltip("comr 远程串口（启动中）")
            .build()
            .context("创建托盘图标失败")?;

        self.status_item = Some(status);
        self.record_item = Some(record);
        self.error_item = Some(error);
        self.tray = Some(tray);
        Ok(())
    }

    fn refresh(&mut self) {
        let peer = self.shared.peer_string();
        let record = self.shared.record_string();
        let error = self.shared.last_error_string();
        let alive = self.shared.serial_alive.load(Ordering::Relaxed);
        let rx = self.shared.stats.rx_bytes.load(Ordering::Relaxed);
        let tx = self.shared.stats.tx_bytes.load(Ordering::Relaxed);

        let state = if error.is_some() || !alive {
            2
        } else if peer.is_some() {
            1
        } else {
            0
        };

        let tip = if let Some(err) = &error {
            format!("comr 出错：{}", first_line(err, 80))
        } else if !alive {
            "comr 串口已断开，请重启 agent".to_string()
        } else if let Some(peer) = &peer {
            format!("comr 调试中：{peer} | 收 {rx} B / 发 {tx} B")
        } else {
            format!("comr 监听中，等待开发机连接 | 收 {rx} B / 发 {tx} B")
        };
        let tip = first_line(&tip, 120);

        if let Some(tray) = &self.tray {
            if tip != self.last_tooltip {
                let _ = tray.set_tooltip(Some(tip.clone()));
                self.last_tooltip = tip;
            }
            if state != self.last_state {
                let _ = tray.set_icon(Some(state_icon(state)));
            }
        }
        self.last_state = state;

        if let Some(item) = &self.status_item {
            item.set_text(match state {
                2 => "状态：异常".to_string(),
                1 => format!("状态：调试中（{}）", peer.unwrap_or_default()),
                _ => "状态：等待连接".to_string(),
            });
        }
        if let Some(item) = &self.record_item {
            item.set_text(match &record {
                Some(path) => format!("录流：{}", file_name(path)),
                None => "录流：已关闭".to_string(),
            });
        }
        if let Some(item) = &self.error_item {
            item.set_text(match &error {
                Some(err) => format!("错误：{}", first_line(err, 60)),
                None => "错误：无".to_string(),
            });
        }
    }

    fn open_record_dir(&self) {
        let Some(path) = self.shared.record_string() else {
            return;
        };
        let _ = std::process::Command::new("explorer")
            .arg(format!("/select,{path}"))
            .spawn();
    }

    fn quit(&mut self, event_loop: &ActiveEventLoop) {
        let _ = self.shutdown_tx.send(true);
        event_loop.exit();
    }
}

impl ApplicationHandler for TrayApp {
    fn window_event(
        &mut self,
        _event_loop: &ActiveEventLoop,
        _window_id: winit::window::WindowId,
        _event: winit::event::WindowEvent,
    ) {
    }

    fn resumed(&mut self, _event_loop: &ActiveEventLoop) {
        if let Err(e) = self.build_tray() {
            self.shared.set_last_error(Some(format!("{e:#}")));
        }
        self.next_refresh = Instant::now();
    }

    fn about_to_wait(&mut self, event_loop: &ActiveEventLoop) {
        while let Ok(event) = MenuEvent::receiver().try_recv() {
            match event.id.0.as_str() {
                "open_dir" => self.open_record_dir(),
                "quit" => {
                    self.quit(event_loop);
                    return;
                }
                _ => {}
            }
        }

        let now = Instant::now();
        if now >= self.next_refresh {
            self.refresh();
            self.next_refresh = now + Duration::from_secs(1);
        }
        event_loop.set_control_flow(ControlFlow::WaitUntil(self.next_refresh));
    }
}

fn state_icon(state: u8) -> Icon {
    let (r, g, b) = match state {
        1 => (52u8, 168u8, 83u8),
        2 => (219u8, 68u8, 55u8),
        _ => (66u8, 133u8, 244u8),
    };
    const SIZE: u32 = 32;
    let mut rgba = Vec::with_capacity((SIZE * SIZE * 4) as usize);
    let center = (SIZE as f32 - 1.0) / 2.0;
    for y in 0..SIZE {
        for x in 0..SIZE {
            let dx = x as f32 - center;
            let dy = y as f32 - center;
            let d = (dx * dx + dy * dy).sqrt();
            let px = if d <= 13.0 {
                [r, g, b, 255]
            } else if d <= 15.2 {
                [30, 30, 30, 255]
            } else {
                [0, 0, 0, 0]
            };
            rgba.extend_from_slice(&px);
        }
    }
    Icon::from_rgba(rgba, SIZE, SIZE).expect("32x32 RGBA 图标")
}

fn file_name(path: &str) -> String {
    std::path::Path::new(path)
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_else(|| path.to_string())
}

fn first_line(text: &str, max_chars: usize) -> String {
    let line = text.lines().next().unwrap_or(text);
    if line.chars().count() <= max_chars {
        line.to_string()
    } else {
        let mut out: String = line.chars().take(max_chars).collect();
        out.push('…');
        out
    }
}
