use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::Args;
use eframe::egui;
use serde::{Deserialize, Serialize};
use tokio::net::tcp::OwnedReadHalf;
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};

use crate::agent::{self, AgentArgs, AgentShared};
use crate::bridge::{self, BridgeShared};
use crate::client;
use crate::proto::{self, HelloOk, Stat};
use crate::record::hex_str;
use crate::serial::Settings;

#[derive(Args)]
pub struct GuiArgs {
    /// 预填目标，如 COM3@192.168.1.10:7001
    pub target: Option<String>,
    /// 从该环境变量预填 token
    #[arg(long, default_value = "COMR_TOKEN")]
    pub token_env: String,
}

impl Default for GuiArgs {
    fn default() -> Self {
        Self {
            target: None,
            token_env: "COMR_TOKEN".to_string(),
        }
    }
}

pub fn run(args: GuiArgs) -> anyhow::Result<()> {
    let title = "comr 远程串口";
    let options = eframe::NativeOptions {
        viewport: egui::ViewportBuilder::default()
            .with_inner_size([1100.0f32, 700.0])
            .with_min_inner_size([820.0f32, 520.0])
            .with_title(title),
        ..Default::default()
    };
    eframe::run_native(
        title,
        options,
        Box::new(move |cc| {
            install_cjk_font(&cc.egui_ctx);
            compact_style(&cc.egui_ctx);
            Ok(Box::new(App::new(args)) as Box<dyn eframe::App>)
        }),
    )
    .map_err(|e| anyhow::anyhow!("GUI 启动失败: {e}"))
}

enum UiCmd {
    Connect { target: String, token: String },
    Disconnect,
    Send(Vec<u8>),
    Ping(u64),
}

enum NetEvent {
    Connected { gen: u64, hello: HelloOk },
    Rx { gen: u64, bytes: Vec<u8> },
    Stat { gen: u64, stat: Stat },
    Pong { gen: u64, seq: u64 },
    RemoteError { gen: u64, message: String },
    Disconnected { gen: u64, reason: String },
    Failed(String),
}

struct Entry {
    at: String,
    dir: &'static str,
    bytes: Vec<u8>,
}

#[derive(Serialize, Deserialize, Clone)]
struct MacroDef {
    name: String,
    mode: String,
    payload: String,
}

#[derive(Serialize, Deserialize, Default)]
struct GuiConfig {
    #[serde(default)]
    last_target: Option<String>,
    #[serde(default)]
    last_tab: String,
    #[serde(default)]
    macros: Vec<MacroDef>,
}

struct HostForm {
    port: String,
    baud: u32,
    data_bits: u8,
    parity: String,
    stop_bits: String,
    flow: String,
    bind: String,
    token: String,
    record: bool,
    record_path: String,
}

impl HostForm {
    fn new(token: String) -> Self {
        Self {
            port: String::new(),
            baud: 9600,
            data_bits: 8,
            parity: "none".to_string(),
            stop_bits: "1".to_string(),
            flow: "none".to_string(),
            bind: "0.0.0.0:7001".to_string(),
            token,
            record: true,
            record_path: String::new(),
        }
    }
}

fn list_serial_ports() -> Vec<(String, String)> {
    let Ok(ports) = serialport::available_ports() else {
        return Vec::new();
    };
    ports
        .into_iter()
        .map(|p| {
            let desc = match &p.port_type {
                serialport::SerialPortType::UsbPort(info) => {
                    let product = info.product.clone().unwrap_or_default();
                    format!("USB {:04X}:{:04X} {}", info.vid, info.pid, product)
                        .trim_end()
                        .to_string()
                }
                serialport::SerialPortType::PciPort => "板载/PCI 串口".to_string(),
                serialport::SerialPortType::BluetoothPort => "蓝牙串口".to_string(),
                serialport::SerialPortType::Unknown => "未知".to_string(),
            };
            (p.port_name, desc)
        })
        .collect()
}

fn config_path() -> Option<PathBuf> {
    let base = std::env::var_os("APPDATA")?;
    Some(PathBuf::from(base).join("comr").join("gui.json"))
}

fn load_config() -> (GuiConfig, Option<PathBuf>) {
    let path = config_path();
    let config = path
        .as_ref()
        .and_then(|p| std::fs::read_to_string(p).ok())
        .and_then(|s| serde_json::from_str::<GuiConfig>(&s).ok())
        .unwrap_or_default();
    (config, path)
}

fn decode(mode: &str, payload: &str) -> Result<Vec<u8>, String> {
    if mode == "hex" {
        client::parse_hex(payload)
    } else {
        Ok(client::parse_text_escapes(payload))
    }
}

fn fmt_bytes(n: u64) -> String {
    match n {
        0..=1023 => format!("{n} B"),
        1024..=1_048_575 => format!("{:.1} KB", n as f64 / 1024.0),
        _ => format!("{:.1} MB", n as f64 / 1_048_576.0),
    }
}

struct App {
    _rt: tokio::runtime::Runtime,
    ui_tx: UnboundedSender<UiCmd>,
    net_rx: UnboundedReceiver<NetEvent>,
    cfg_path: Option<PathBuf>,
    config: GuiConfig,
    cfg_dirty_at: Option<Instant>,

    target: String,
    token: String,
    /// "stream" = 界面收发；"bridge" = 桥接到本机虚拟 COM 口
    conn_mode: String,
    gen: u64,
    connecting: bool,
    hello: Option<HelloOk>,
    notice: Option<(String, bool)>,

    entries: VecDeque<Entry>,
    paused: bool,
    hide_tx: bool,
    rx_total: u64,
    tx_total: u64,

    server_stat: Option<Stat>,
    rtt_ms: Option<f64>,
    ping_seq: u64,
    pending_pings: HashMap<u64, Instant>,

    send_mode: String,
    send_text: String,
    macros: Vec<MacroDef>,

    tab: String,
    ports: Vec<(String, String)>,
    host: HostForm,
    host_shared: Option<Arc<AgentShared>>,
    host_stop: Option<tokio::sync::watch::Sender<bool>>,
    host_running: bool,

    bridge_shared: Option<Arc<BridgeShared>>,
    bridge_stop: Option<tokio::sync::watch::Sender<bool>>,
    bridge_running: bool,
    bridge_user_port: Option<String>,
    bridge_port_pref: String,
}

impl App {
    fn new(args: GuiArgs) -> App {
        let (config, cfg_path) = load_config();
        let token = std::env::var(&args.token_env).unwrap_or_default();
        let target = args
            .target
            .or_else(|| config.last_target.clone())
            .unwrap_or_default();
        let tab = if config.last_tab == "host" {
            "host".to_string()
        } else {
            "remote".to_string()
        };
        let macros = if config.macros.is_empty() {
            vec![MacroDef {
                name: "示例-文本OK".to_string(),
                mode: "text".to_string(),
                payload: "OK\\r\\n".to_string(),
            }]
        } else {
            config.macros.clone()
        };

        let rt = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .expect("创建 tokio 运行时失败");
        let (ui_tx, ui_rx) = unbounded_channel();
        let (net_tx, net_rx) = unbounded_channel();
        rt.spawn(net_task(ui_rx, net_tx));

        let mut app = App {
            _rt: rt,
            ui_tx,
            net_rx,
            cfg_path,
            config,
            cfg_dirty_at: None,
            target,
            token: token.clone(),
            conn_mode: "stream".to_string(),
            gen: 0,
            connecting: false,
            hello: None,
            notice: None,
            entries: VecDeque::new(),
            paused: false,
            hide_tx: false,
            rx_total: 0,
            tx_total: 0,
            server_stat: None,
            rtt_ms: None,
            ping_seq: 0,
            pending_pings: HashMap::new(),
            send_mode: "hex".to_string(),
            send_text: String::new(),
            macros,
            tab,
            ports: Vec::new(),
            host: HostForm::new(token),
            host_shared: None,
            host_stop: None,
            host_running: false,
            bridge_shared: None,
            bridge_stop: None,
            bridge_running: false,
            bridge_user_port: None,
            bridge_port_pref: String::new(),
        };
        app.refresh_ports();
        app
    }

    fn refresh_ports(&mut self) {
        self.ports = list_serial_ports();
        if self.host.port.is_empty() {
            if let Some((name, _)) = self.ports.first() {
                self.host.port = name.clone();
            }
        }
    }

    fn start_host(&mut self) {
        let mut token = self.host.token.trim().to_string();
        if token.is_empty() {
            token = std::env::var("COMR_TOKEN").unwrap_or_default().trim().to_string();
            self.host.token = token.clone();
        }
        if token.is_empty() {
            self.notice = Some((
                "请填写访问口令（或先设置环境变量 COMR_TOKEN）".to_string(),
                true,
            ));
            return;
        }
        let path = self.host.record_path.trim();
        let args = AgentArgs {
            port: self.host.port.trim().to_string(),
            baud: self.host.baud,
            data_bits: self.host.data_bits,
            parity: self.host.parity.clone(),
            stop_bits: self.host.stop_bits.clone(),
            flow: self.host.flow.clone(),
            bind: self.host.bind.trim().to_string(),
            token_env: "COMR_TOKEN".to_string(),
            record: if path.is_empty() {
                None
            } else {
                Some(PathBuf::from(path))
            },
            no_record: !self.host.record,
            tray: false,
        };
        let shared = Arc::new(AgentShared::new());
        let (tx, rx) = tokio::sync::watch::channel(false);
        let token = self.host.token.clone();
        let shared_bg = shared.clone();
        self._rt.spawn(async move {
            if let Err(e) = agent::run(args, token, shared_bg.clone(), rx).await {
                shared_bg.set_last_error(Some(format!("{e:#}")));
            }
            shared_bg.finished.store(true, Ordering::Relaxed);
        });
        self.host_shared = Some(shared);
        self.host_stop = Some(tx);
        self.host_running = true;
        self.notice = Some((format!("串口服务启动中：{}", self.host.port), false));
    }

    fn stop_host(&mut self) {
        if let Some(tx) = self.host_stop.take() {
            let _ = tx.send(true);
        }
        self.host_running = false;
    }

    fn start_bridge(&mut self) {
        let mut token = self.token.trim().to_string();
        if token.is_empty() {
            token = std::env::var("COMR_TOKEN").unwrap_or_default().trim().to_string();
            self.token = token.clone();
        }
        if token.is_empty() {
            self.notice = Some((
                "请填写访问口令（或先设置环境变量 COMR_TOKEN）".to_string(),
                true,
            ));
            return;
        }
        let remote = self
            .target
            .rsplit_once('@')
            .map(|(_, r)| r)
            .unwrap_or(&self.target)
            .trim()
            .to_string();
        if remote.is_empty() {
            self.notice = Some((
                "目标填远端地址，如 192.168.1.10:7001（桥接模式不需要本地口前缀）".to_string(),
                true,
            ));
            return;
        }
        let settings = match Settings::from_parts(
            self.host.baud,
            self.host.data_bits,
            &self.host.parity,
            &self.host.stop_bits,
            &self.host.flow,
        ) {
            Ok(s) => s,
            Err(e) => {
                self.notice = Some((format!("串口参数无效：{e:#}"), true));
                return;
            }
        };
        let pref = self.bridge_port_pref.trim().to_string();
        let pair = match crate::vport::ensure_pair(Some(pref.as_str())) {
            Ok(vp) => vp,
            Err(e) => {
                self.notice = Some((format!("创建虚拟口失败：{e:#}"), true));
                return;
            }
        };
        let (local, user_port) = (pair.bridge_port.clone(), pair.user_port.clone());

        let shared = Arc::new(BridgeShared::new());
        if let Ok(mut g) = shared.user_port.lock() {
            *g = Some(user_port.clone());
        }
        let (tx, rx) = tokio::sync::watch::channel(false);
        let shared_bg = shared.clone();
        self._rt.spawn(async move {
            let _ = bridge::run_instance(local, settings, remote, token, shared_bg, rx, true).await;
        });
        self.bridge_shared = Some(shared);
        self.bridge_stop = Some(tx);
        self.bridge_running = true;
        self.bridge_user_port = Some(user_port.clone());
        self.notice = Some((format!("桥接启动中：本地程序请打开 {user_port}"), false));
    }

    fn stop_bridge(&mut self) {
        if let Some(tx) = self.bridge_stop.take() {
            let _ = tx.send(true);
        }
        self.bridge_running = false;
        self.bridge_shared = None;
        self.notice = Some(("桥接已停止（虚拟口对保留，下次直接复用）".to_string(), false));
    }

    fn save_config(&mut self) {
        self.cfg_dirty_at = None;
        self.config.last_target = Some(self.target.clone());
        self.config.last_tab = self.tab.clone();
        self.config.macros = self.macros.clone();
        let Some(path) = &self.cfg_path else { return };
        if let Some(dir) = path.parent() {
            let _ = std::fs::create_dir_all(dir);
        }
        if let Ok(text) = serde_json::to_string_pretty(&self.config) {
            let _ = std::fs::write(path, text);
        }
    }

    fn push_entry(&mut self, dir: &'static str, bytes: Vec<u8>) {
        let at = chrono::Local::now().format("%H:%M:%S%.3f").to_string();
        self.entries.push_back(Entry { at, dir, bytes });
        while self.entries.len() > 20_000 {
            self.entries.pop_front();
        }
    }

    fn transmit(&mut self, bytes: Vec<u8>) {
        if self.gen == 0 {
            self.notice = Some(("未连接，无法发送".to_string(), true));
            return;
        }
        if bytes.is_empty() {
            self.notice = Some(("没有可发送的字节".to_string(), true));
            return;
        }
        let _ = self.ui_tx.send(UiCmd::Send(bytes.clone()));
        self.tx_total += bytes.len() as u64;
        self.push_entry("TX", bytes);
    }

    fn send_from_box(&mut self) {
        match decode(&self.send_mode, &self.send_text) {
            Ok(bytes) => self.transmit(bytes),
            Err(e) => self.notice = Some((format!("格式错误：{e}"), true)),
        }
    }

    fn send_macro(&mut self, idx: usize) {
        let Some(m) = self.macros.get(idx) else { return };
        let (mode, payload) = (m.mode.clone(), m.payload.clone());
        match decode(&mode, &payload) {
            Ok(bytes) => self.transmit(bytes),
            Err(e) => {
                self.notice = Some((format!("宏 {} 格式错误：{e}", idx + 1), true));
            }
        }
    }

    fn drain_net(&mut self) {
        while let Ok(ev) = self.net_rx.try_recv() {
            match ev {
                NetEvent::Connected { gen, hello } => {
                    self.gen = gen;
                    self.connecting = false;
                    self.notice = Some((
                        format!("已连接 {} @ {} {}", hello.port, hello.baud, hello.flow),
                        false,
                    ));
                    self.hello = Some(hello);
                    self.entries.clear();
                    self.rx_total = 0;
                    self.tx_total = 0;
                    self.server_stat = None;
                    self.rtt_ms = None;
                    self.pending_pings.clear();
                }
                NetEvent::Rx { gen, bytes } => {
                    if gen != self.gen {
                        continue;
                    }
                    self.rx_total += bytes.len() as u64;
                    if !self.paused {
                        self.push_entry("RX", bytes);
                    }
                }
                NetEvent::Stat { gen, stat } => {
                    if gen == self.gen {
                        self.server_stat = Some(stat);
                    }
                }
                NetEvent::Pong { gen, seq } => {
                    if gen != self.gen {
                        continue;
                    }
                    if let Some(t0) = self.pending_pings.remove(&seq) {
                        self.rtt_ms = Some(t0.elapsed().as_secs_f64() * 1000.0);
                    }
                }
                NetEvent::RemoteError { gen, message } => {
                    if gen == self.gen {
                        self.notice = Some((message, true));
                    }
                }
                NetEvent::Disconnected { gen, reason } => {
                    if gen == self.gen {
                        self.gen = 0;
                        self.connecting = false;
                        self.hello = None;
                        self.rtt_ms = None;
                        self.notice = Some((reason, true));
                    }
                }
                NetEvent::Failed(msg) => {
                    self.connecting = false;
                    self.notice = Some((msg, true));
                }
            }
        }
    }

    fn host_panel(&mut self, ui: &mut egui::Ui) {
        let running = self.host_running;
        if let Some((msg, is_err)) = &self.notice {
            let color = if *is_err {
                egui::Color32::from_rgb(0xd0, 0x30, 0x30)
            } else {
                egui::Color32::from_rgb(0x2e, 0xa0, 0x43)
            };
            ui.label(egui::RichText::new(msg).color(color));
            ui.add_space(4.0);
        }
        egui::CollapsingHeader::new("串口与网络")
            .default_open(true)
            .show(ui, |ui| {
                egui::Grid::new("host-grid")
                    .num_columns(2)
                    .spacing([8.0, 6.0])
                    .show(ui, |ui| {
                        ui.label("串口");
                        ui.horizontal(|ui| {
                            let current = if self.host.port.is_empty() {
                                "（未选择）".to_string()
                            } else {
                                let desc = self
                                    .ports
                                    .iter()
                                    .find(|(name, _)| name == &self.host.port)
                                    .map(|(_, d)| d.clone())
                                    .unwrap_or_default();
                                format!("{}  {}", self.host.port, desc)
                            };
                            egui::ComboBox::from_id_salt("host-port")
                                .selected_text(current)
                                .width(300.0)
                                .show_ui(ui, |ui| {
                                    for (name, desc) in &self.ports {
                                        let text = if desc.is_empty() {
                                            name.clone()
                                        } else {
                                            format!("{name}  {desc}")
                                        };
                                        ui.selectable_value(&mut self.host.port, name.clone(), text);
                                    }
                                });
                            if ui.add_enabled(!running, egui::Button::new("刷新")).clicked() {
                                self.refresh_ports();
                            }
                        });
                        ui.end_row();

                        ui.label("波特率");
                        ui.horizontal(|ui| {
                            ui.add_enabled(
                                !running,
                                egui::DragValue::new(&mut self.host.baud)
                                    .range(300..=921_600)
                                    .speed(50.0),
                            );
                            ui.label("数据位");
                            egui::ComboBox::from_id_salt("host-bits")
                                .selected_text(self.host.data_bits.to_string())
                                .width(50.0)
                                .show_ui(ui, |ui| {
                                    for bits in [5u8, 6, 7, 8] {
                                        ui.selectable_value(
                                            &mut self.host.data_bits,
                                            bits,
                                            bits.to_string(),
                                        );
                                    }
                                });
                        });
                        ui.end_row();

                        ui.label("校验");
                        ui.horizontal(|ui| {
                            egui::ComboBox::from_id_salt("host-parity")
                                .selected_text(&self.host.parity)
                                .width(80.0)
                                .show_ui(ui, |ui| {
                                    for p in ["none", "odd", "even"] {
                                        ui.selectable_value(
                                            &mut self.host.parity,
                                            p.to_string(),
                                            p,
                                        );
                                    }
                                });
                            ui.label("停止位");
                            egui::ComboBox::from_id_salt("host-stop")
                                .selected_text(&self.host.stop_bits)
                                .width(50.0)
                                .show_ui(ui, |ui| {
                                    for s in ["1", "2"] {
                                        ui.selectable_value(
                                            &mut self.host.stop_bits,
                                            s.to_string(),
                                            s,
                                        );
                                    }
                                });
                            ui.label("流控");
                            egui::ComboBox::from_id_salt("host-flow")
                                .selected_text(&self.host.flow)
                                .width(90.0)
                                .show_ui(ui, |ui| {
                                    for f in ["none", "hardware", "software"] {
                                        ui.selectable_value(
                                            &mut self.host.flow,
                                            f.to_string(),
                                            f,
                                        );
                                    }
                                });
                        });
                        ui.end_row();

                        ui.label("监听地址");
                        ui.add_enabled(
                            !running,
                            egui::TextEdit::singleline(&mut self.host.bind)
                                .desired_width(200.0)
                                .hint_text("0.0.0.0:7001"),
                        );
                        ui.end_row();

                        ui.label("访问口令");
                        ui.horizontal(|ui| {
                            ui.add_enabled(
                                !running,
                                egui::TextEdit::singleline(&mut self.host.token)
                                    .password(true)
                                    .desired_width(200.0),
                            );
                            if ui.add_enabled(!running, egui::Button::new("取环境变量")).clicked() {
                                match std::env::var("COMR_TOKEN") {
                                    Ok(v) => self.host.token = v,
                                    Err(_) => {
                                        self.notice =
                                            Some(("环境变量 COMR_TOKEN 未设置".to_string(), true))
                                    }
                                }
                            }
                        });
                        ui.end_row();

                        ui.label("录流");
                        ui.horizontal(|ui| {
                            ui.add_enabled(!running, egui::Checkbox::new(&mut self.host.record, "写入 JSONL"));
                            ui.add_enabled(
                                !running && self.host.record,
                                egui::TextEdit::singleline(&mut self.host.record_path)
                                    .desired_width(260.0)
                                    .hint_text("留空 = 当前目录 comr-<串口>-<时间>.jsonl"),
                            );
                        });
                        ui.end_row();
                    });

                ui.add_space(4.0);
                ui.horizontal(|ui| {
                    if running {
                        if ui.button("停止服务").clicked() {
                            self.stop_host();
                        }
                        ui.label(egui::RichText::new("服务运行中").color(egui::Color32::from_rgb(0x2e, 0xa0, 0x43)));
                    } else {
                        let ready = !self.host.port.trim().is_empty()
                            && !self.host.bind.trim().is_empty();
                        if ui.add_enabled(ready, egui::Button::new("启动服务")).clicked() {
                            self.start_host();
                        }
                        if !ready {
                            ui.label(
                                egui::RichText::new("请先选择串口")
                                    .color(egui::Color32::from_rgb(0xc0, 0x6c, 0x00)),
                            );
                        }
                    }
                });
            });

        ui.add_space(6.0);
        egui::CollapsingHeader::new("运行状态")
            .default_open(true)
            .show(ui, |ui| {
                egui::Grid::new("host-status-grid")
                    .num_columns(2)
                    .spacing([8.0, 4.0])
                    .show(ui, |ui| {
                        ui.label("服务");
                        if self.host_running {
                            ui.label(
                                egui::RichText::new("运行中")
                                    .color(egui::Color32::from_rgb(0x2e, 0xa0, 0x43)),
                            );
                        } else {
                            ui.label("未运行");
                        }
                        ui.end_row();

                        if let Some(shared) = &self.host_shared {
                            if let Some(err) = shared.last_error_string() {
                                ui.label("错误");
                                ui.label(
                                    egui::RichText::new(err)
                                        .color(egui::Color32::from_rgb(0xd0, 0x30, 0x30)),
                                );
                                ui.end_row();
                            }
                            if let Some(adapter) = shared.adapter.lock().ok().and_then(|g| g.clone())
                            {
                                ui.label("适配器");
                                ui.label(adapter);
                                ui.end_row();
                            }
                            ui.label("客户端");
                            ui.label(shared.peer_string().unwrap_or_else(|| "（无）".to_string()));
                            ui.end_row();

                            let stats = &shared.stats;
                            ui.label("收发");
                            ui.label(format!(
                                "收 {} B / 发 {} B",
                                stats.rx_bytes.load(Ordering::Relaxed),
                                stats.tx_bytes.load(Ordering::Relaxed)
                            ));
                            ui.end_row();

                            if let Some(up) = shared.uptime() {
                                ui.label("已运行");
                                ui.label(format!("{:.0}s", up.as_secs_f64()));
                                ui.end_row();
                            }
                            if let Some(path) = shared.record_string() {
                                ui.label("录流文件");
                                ui.label(path);
                                ui.end_row();
                            }
                        }
                        ui.label("监听地址");
                        ui.label(self.host.bind.clone());
                        ui.end_row();
                    });
            });

        ui.add_space(6.0);
        ui.label(
            egui::RichText::new(
                "提示：启动后串口被本程序独占；请先停掉占用该串口的 POS 秤服务。开发机用「远程调试」页连接 本机IP:端口。",
            )
            .small()
            .weak(),
        );
    }

    fn conn_bar(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label("目标");
            ui.add(
                egui::TextEdit::singleline(&mut self.target)
                    .desired_width(280.0)
                    .hint_text("192.168.1.10:7001"),
            );
            ui.label("口令");
            ui.add(
                egui::TextEdit::singleline(&mut self.token)
                    .password(true)
                    .desired_width(120.0),
            );
            let busy = self.gen != 0 || self.connecting || self.bridge_running;
            ui.add_enabled_ui(!busy, |ui| {
                ui.label("方式");
                ui.selectable_value(&mut self.conn_mode, "stream".to_string(), "界面收发");
                ui.selectable_value(&mut self.conn_mode, "bridge".to_string(), "桥接到本机 COM 口");
            });
            let idle = self.gen == 0 && !self.connecting && !self.bridge_running;
            if idle {
                let ready = !self.target.trim().is_empty();
                let label = if self.conn_mode == "bridge" {
                    "连接并创建本地口"
                } else {
                    "连接"
                };
                if ui.add_enabled(ready, egui::Button::new(label)).clicked() {
                    if self.conn_mode == "bridge" {
                        self.start_bridge();
                    } else {
                        if self.token.trim().is_empty() {
                            if let Ok(v) = std::env::var("COMR_TOKEN") {
                                self.token = v.trim().to_string();
                            }
                        }
                        self.connecting = true;
                        self.notice = None;
                        let _ = self.ui_tx.send(UiCmd::Connect {
                            target: self.target.clone(),
                            token: self.token.clone(),
                        });
                    }
                }
            } else if ui.button("断开").clicked() {
                if self.bridge_running {
                    self.stop_bridge();
                } else {
                    let _ = self.ui_tx.send(UiCmd::Disconnect);
                    self.gen = 0;
                    self.connecting = false;
                    self.hello = None;
                    self.notice = Some(("已断开".to_string(), false));
                }
            }

            if self.bridge_running {
                let alive = self
                    .bridge_shared
                    .as_ref()
                    .map(|s| s.connected.load(Ordering::Relaxed))
                    .unwrap_or(false);
                if alive {
                    ui.colored_label(egui::Color32::from_rgb(80, 200, 120), "● 桥接中");
                } else {
                    ui.colored_label(egui::Color32::from_rgb(230, 180, 60), "● 桥接连接中…");
                }
            } else if self.connecting {
                ui.colored_label(egui::Color32::from_rgb(230, 180, 60), "● 连接中…");
            } else if self.gen != 0 {
                ui.colored_label(egui::Color32::from_rgb(80, 200, 120), "● 已连接");
            } else {
                ui.colored_label(egui::Color32::GRAY, "○ 未连接");
            }

            if self.gen != 0 && ui.button("Ping").clicked() {
                self.ping_seq += 1;
                self.pending_pings.insert(self.ping_seq, Instant::now());
                let _ = self.ui_tx.send(UiCmd::Ping(self.ping_seq));
            }
            if let Some(rtt) = self.rtt_ms {
                ui.label(format!("RTT {rtt:.1} ms"));
            }
        });
        if let Some(hello) = &self.hello {
            let mut line = format!(
                "远端 {} @ {} {}{}{} 流控 {}  版本 {}  启动 {}",
                hello.port,
                hello.baud,
                hello.data_bits,
                match hello.parity.as_str() {
                    "odd" => "O",
                    "even" => "E",
                    _ => "N",
                },
                hello.stop_bits,
                hello.flow,
                hello.agent_version,
                hello.started_at
            );
            if let Some(adapter) = &hello.adapter {
                line.push_str(&format!("  适配器 {adapter}"));
            }
            if let Some(record) = &hello.record_file {
                line.push_str(&format!("  录流 {record}"));
            }
            ui.label(egui::RichText::new(line).small().weak());
        }
    }

    fn bridge_bar(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            if self.bridge_running {
                if let Some(shared) = &self.bridge_shared {
                    let s = &shared.stats;
                    let remote = shared
                        .remote_string()
                        .map(|r| r.split('@').next().unwrap_or("").trim().to_string())
                        .unwrap_or_default();
                    let user_port = self.bridge_user_port.clone().unwrap_or_default();
                    if remote.is_empty() {
                        ui.colored_label(
                            egui::Color32::from_rgb(230, 180, 60),
                            format!("正在连接远端，本机程序请先打开 {user_port}"),
                        );
                    } else {
                        ui.colored_label(
                            egui::Color32::from_rgb(80, 200, 120),
                            format!("远端 {remote} → 本机 {user_port}：调试程序请打开 {user_port}"),
                        );
                    }
                    ui.label(format!(
                        "收 {} / 发 {}",
                        fmt_bytes(s.rx_bytes.load(Ordering::Relaxed)),
                        fmt_bytes(s.tx_bytes.load(Ordering::Relaxed))
                    ));
                    let dropped = s.tx_dropped.load(Ordering::Relaxed);
                    if dropped > 0 {
                        ui.colored_label(
                            egui::Color32::from_rgb(230, 180, 60),
                            format!("丢 {}（本地程序未读取）", fmt_bytes(dropped)),
                        );
                    }
                    if let Some(err) = shared.error_string() {
                        ui.colored_label(egui::Color32::from_rgb(230, 90, 90), err);
                    }
                }
            } else if self.conn_mode == "bridge" {
                ui.label("本机口");
                ui.add(
                    egui::TextEdit::singleline(&mut self.bridge_port_pref)
                        .desired_width(90.0)
                        .hint_text("自动"),
                );
                ui.label(
                    egui::RichText::new(
                        "留空=自动。填 COM30 优先复用含该口的一对，没有就按该名字新建（首次新建需管理员）；连接后按提示打开它。参数沿用「本机服务」页设置",
                    )
                    .small()
                    .weak(),
                );
            }
        });
    }

    fn status_bar(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.label(format!(
                "本地 收 {} / 发 {}",
                fmt_bytes(self.rx_total),
                fmt_bytes(self.tx_total)
            ));
            if let Some(stat) = &self.server_stat {
                ui.separator();
                ui.label(format!(
                    "agent 收 {} / 发 {}  运行 {}s",
                    fmt_bytes(stat.rx_bytes),
                    fmt_bytes(stat.tx_bytes),
                    stat.uptime_ms / 1000
                ));
            }
            if let Some((text, is_error)) = &self.notice {
                ui.separator();
                let color = if *is_error {
                    egui::Color32::from_rgb(230, 90, 90)
                } else {
                    egui::Color32::from_rgb(80, 200, 120)
                };
                ui.colored_label(color, text);
            }
        });
    }

    fn send_panel(&mut self, ui: &mut egui::Ui) {
        ui.heading("发送");
        ui.horizontal(|ui| {
            egui::ComboBox::from_id_salt("send-mode")
                .selected_text(if self.send_mode == "hex" { "HEX" } else { "文本" })
                .width(64.0)
                .show_ui(ui, |ui| {
                    ui.selectable_value(&mut self.send_mode, "hex".to_string(), "HEX");
                    ui.selectable_value(&mut self.send_mode, "text".to_string(), "文本");
                });
            ui.label(
                egui::RichText::new("Ctrl+Enter 发送")
                    .small()
                    .weak(),
            );
        });
        let resp = ui.add(
            egui::TextEdit::multiline(&mut self.send_text)
                .desired_rows(3)
                .desired_width(f32::INFINITY)
                .hint_text("HEX：02 30 30 03   文本：OK\\r\\n"),
        );
        let ctrl_enter = resp.has_focus()
            && ui
                .ctx()
                .input(|i| i.modifiers.ctrl && i.key_pressed(egui::Key::Enter));
        ui.horizontal(|ui| {
            if ui.button("发送").clicked() || ctrl_enter {
                self.send_from_box();
            }
            if ui.button("清空").clicked() {
                self.send_text.clear();
            }
        });

        ui.separator();
        ui.heading("宏");
        ui.label(egui::RichText::new("常用指令一键发送，保存在 gui.json").small().weak());

        let mut send_idx: Option<usize> = None;
        let mut remove_idx: Option<usize> = None;
        let mut changed = false;
        let count = self.macros.len();
        for i in 0..count {
            let m = &mut self.macros[i];
            ui.horizontal(|ui| {
                changed |= ui
                    .add(egui::TextEdit::singleline(&mut m.name).desired_width(72.0))
                    .changed();
                egui::ComboBox::from_id_salt(("macro-mode", i))
                    .selected_text(if m.mode == "hex" { "HEX" } else { "文本" })
                    .width(56.0)
                    .show_ui(ui, |ui| {
                        ui.selectable_value(&mut m.mode, "hex".to_string(), "HEX");
                        ui.selectable_value(&mut m.mode, "text".to_string(), "文本");
                    });
                changed |= ui
                    .add(egui::TextEdit::singleline(&mut m.payload).desired_width(140.0))
                    .changed();
                if ui.button("发送").clicked() {
                    send_idx = Some(i);
                }
                if ui.button("删").clicked() {
                    remove_idx = Some(i);
                }
            });
        }
        ui.horizontal(|ui| {
            if ui.button("＋ 新增宏").clicked() {
                self.macros.push(MacroDef {
                    name: format!("宏{}", self.macros.len() + 1),
                    mode: "hex".to_string(),
                    payload: String::new(),
                });
                changed = true;
            }
        });
        if changed {
            self.cfg_dirty_at = Some(Instant::now());
        }
        if let Some(i) = remove_idx {
            self.macros.remove(i);
            self.cfg_dirty_at = Some(Instant::now());
        }
        if let Some(i) = send_idx {
            self.send_macro(i);
        }
    }

    fn stream_panel(&mut self, ui: &mut egui::Ui) {
        ui.horizontal(|ui| {
            ui.heading("收发流水");
            ui.checkbox(&mut self.paused, "暂停");
            ui.checkbox(&mut self.hide_tx, "隐藏 TX");
            if ui.button("清空").clicked() {
                self.entries.clear();
            }
            ui.label(
                egui::RichText::new(format!("{} 条 · 点击行复制 HEX", self.entries.len()))
                    .small()
                    .weak(),
            );
        });
        ui.separator();

        if self.entries.is_empty() {
            ui.add_space(40.0);
            ui.vertical_centered(|ui| {
                ui.label(
                    egui::RichText::new("尚无数据。连接 agent 后，串口收到的字节会实时出现在这里。")
                        .weak(),
                );
            });
            return;
        }

        let shown: Vec<usize> = if self.hide_tx {
            self.entries
                .iter()
                .enumerate()
                .filter(|(_, e)| e.dir != "TX")
                .map(|(i, _)| i)
                .collect()
        } else {
            (0..self.entries.len()).collect()
        };
        let row_h = ui.text_style_height(&egui::TextStyle::Monospace) + 3.0;
        let entries = &self.entries;
        let mut copy: Option<String> = None;
        egui::ScrollArea::vertical()
            .auto_shrink([false, false])
            .stick_to_bottom(!self.paused)
            .show_rows(ui, row_h, shown.len(), |ui, range| {
                for slot in range {
                    let e = &entries[shown[slot]];
                    let (color, hex) = if e.dir == "RX" {
                        (
                            egui::Color32::from_rgb(120, 220, 150),
                            short_hex(&e.bytes),
                        )
                    } else {
                        (
                            egui::Color32::from_rgb(130, 180, 255),
                            short_hex(&e.bytes),
                        )
                    };
                    let line = format!("{} {} {:>5}B  {}", e.at, e.dir, e.bytes.len(), hex);
                    let resp = ui.add(
                        egui::Label::new(egui::RichText::new(line).monospace().color(color))
                            .sense(egui::Sense::click()),
                    );
                    if resp.clicked() {
                        copy = Some(hex_str(&e.bytes));
                    }
                }
            });
        if let Some(text) = copy {
            ui.ctx().copy_text(text);
        }
    }
}

fn short_hex(bytes: &[u8]) -> String {
    const MAX: usize = 48;
    let shown = &bytes[..bytes.len().min(MAX)];
    let mut out = hex_str(shown);
    if bytes.len() > MAX {
        out.push_str(&format!(" …(+{})", bytes.len() - MAX));
    }
    out
}

impl eframe::App for App {
    fn ui(&mut self, ui: &mut egui::Ui, _frame: &mut eframe::Frame) {
        self.drain_net();

        if let Some(t0) = self.cfg_dirty_at {
            if t0.elapsed() > Duration::from_millis(800) {
                self.save_config();
            }
        }

        if self.host_running {
            if let Some(shared) = &self.host_shared {
                if shared.finished.load(Ordering::Relaxed) {
                    self.host_running = false;
                    self.host_stop = None;
                }
            }
        }

        if self.bridge_running {
            if let Some(shared) = &self.bridge_shared {
                if shared.finished.load(Ordering::Relaxed) {
                    if let Some(err) = shared.error_string() {
                        self.notice = Some((format!("桥接中断：{err}"), true));
                    }
                    self.bridge_running = false;
                    self.bridge_stop = None;
                }
            }
        }

        egui::Panel::top("conn").show(ui, |ui| {
            ui.add_space(2.0);
            ui.horizontal(|ui| {
                let r1 = ui.selectable_value(&mut self.tab, "remote".to_string(), "远程调试");
                let r2 = ui.selectable_value(&mut self.tab, "host".to_string(), "本机服务");
                if r1.clicked() || r2.clicked() {
                    self.cfg_dirty_at = Some(Instant::now());
                }
                ui.separator();
                if self.tab == "remote" {
                    self.conn_bar(ui);
                } else {
                    ui.label(
                        egui::RichText::new("在本机占用串口，供远程调试连接")
                            .weak()
                            .small(),
                    );
                }
            });
            if self.tab == "remote" {
                self.bridge_bar(ui);
            }
            ui.add_space(2.0);
        });

        if self.tab == "host" {
            egui::CentralPanel::default_margins().show(ui, |ui| {
                egui::ScrollArea::vertical()
                    .id_salt("host-scroll")
                    .show(ui, |ui| {
                        self.host_panel(ui);
                    });
            });
        } else {
            egui::Panel::bottom("status").show(ui, |ui| {
                self.status_bar(ui);
            });
            egui::Panel::right("side")
                .default_size(330.0)
                .resizable(true)
                .show(ui, |ui| {
                    egui::ScrollArea::vertical()
                        .id_salt("side-scroll")
                        .show(ui, |ui| {
                            self.send_panel(ui);
                        });
                });
            egui::CentralPanel::default_margins().show(ui, |ui| {
                self.stream_panel(ui);
            });
        }

        let interval = if self.gen != 0 || self.connecting || self.host_running {
            Duration::from_millis(50)
        } else {
            Duration::from_millis(250)
        };
        ui.ctx().request_repaint_after(interval);
    }
}

async fn net_task(mut ui_rx: UnboundedReceiver<UiCmd>, net_tx: UnboundedSender<NetEvent>) {
    let mut writer: Option<tokio::net::tcp::OwnedWriteHalf> = None;
    let mut gen: u64 = 0;
    while let Some(cmd) = ui_rx.recv().await {
        match cmd {
            UiCmd::Connect { target, token } => {
                if writer.is_some() {
                    let _ = net_tx.send(NetEvent::Failed("已连接，请先断开".to_string()));
                    continue;
                }
                match client::connect(&target, &token).await {
                    Ok(conn) => {
                        gen += 1;
                        let my_gen = gen;
                        writer = Some(conn.wr);
                        let _ = net_tx.send(NetEvent::Connected {
                            gen: my_gen,
                            hello: conn.hello,
                        });
                        tokio::spawn(reader_task(conn.rd, my_gen, net_tx.clone()));
                    }
                    Err(e) => {
                        let _ = net_tx.send(NetEvent::Failed(format!("{e:#}")));
                    }
                }
            }
            UiCmd::Disconnect => {
                writer = None;
            }
            UiCmd::Send(bytes) => {
                if let Some(w) = &mut writer {
                    if let Err(e) = proto::write_frame(w, proto::KIND_DATA, &bytes).await {
                        writer = None;
                        let _ = net_tx.send(NetEvent::Disconnected {
                            gen,
                            reason: format!("发送失败：{e}"),
                        });
                    }
                }
            }
            UiCmd::Ping(seq) => {
                if let Some(w) = &mut writer {
                    if proto::write_frame(w, proto::KIND_PING, &seq.to_le_bytes())
                        .await
                        .is_err()
                    {
                        writer = None;
                        let _ = net_tx.send(NetEvent::Disconnected {
                            gen,
                            reason: "连接已断开".to_string(),
                        });
                    }
                }
            }
        }
    }
}

async fn reader_task(
    mut rd: OwnedReadHalf,
    gen: u64,
    net_tx: UnboundedSender<NetEvent>,
) {
    loop {
        match proto::read_frame(&mut rd).await {
            Ok(Some(frame)) => {
                let event = match frame.kind {
                    proto::KIND_DATA => NetEvent::Rx {
                        gen,
                        bytes: frame.payload,
                    },
                    proto::KIND_STAT => match serde_json::from_slice::<Stat>(&frame.payload) {
                        Ok(stat) => NetEvent::Stat { gen, stat },
                        Err(_) => continue,
                    },
                    proto::KIND_PONG => {
                        if frame.payload.len() == 8 {
                            let seq = u64::from_le_bytes(frame.payload.try_into().unwrap());
                            NetEvent::Pong { gen, seq }
                        } else {
                            continue;
                        }
                    }
                    proto::KIND_ERROR => {
                        let message = serde_json::from_slice::<proto::ErrorMsg>(&frame.payload)
                            .map(|e| format!("agent 错误：[{}] {}", e.code, e.message))
                            .unwrap_or_else(|_| {
                                format!("agent 错误：{}", String::from_utf8_lossy(&frame.payload))
                            });
                        NetEvent::RemoteError { gen, message }
                    }
                    _ => continue,
                };
                if net_tx.send(event).is_err() {
                    break;
                }
            }
            Ok(None) => {
                let _ = net_tx.send(NetEvent::Disconnected {
                    gen,
                    reason: "agent 已断开连接".to_string(),
                });
                break;
            }
            Err(e) => {
                let _ = net_tx.send(NetEvent::Disconnected {
                    gen,
                    reason: format!("读取失败：{e}"),
                });
                break;
            }
        }
    }
}

fn install_cjk_font(ctx: &egui::Context) {
    const CANDIDATES: &[&str] = &[
        r"C:\Windows\Fonts\msyh.ttc",
        r"C:\Windows\Fonts\msyh.ttf",
        r"C:\Windows\Fonts\msyhbd.ttc",
        r"C:\Windows\Fonts\simhei.ttf",
        r"C:\Windows\Fonts\simsun.ttc",
    ];
    let Some(bytes) = CANDIDATES.iter().find_map(|p| std::fs::read(p).ok()) else {
        return;
    };
    let mut fonts = egui::FontDefinitions::default();
    fonts.font_data.insert(
        "cjk".to_string(),
        std::sync::Arc::new(egui::FontData::from_owned(bytes)),
    );
    for family in [egui::FontFamily::Proportional, egui::FontFamily::Monospace] {
        fonts
            .families
            .entry(family)
            .or_default()
            .insert(0, "cjk".to_string());
    }
    ctx.set_fonts(fonts);
}

fn compact_style(ctx: &egui::Context) {
    ctx.all_styles_mut(|style| {
        style.spacing.item_spacing = egui::vec2(6.0, 4.0);
        style.spacing.button_padding = egui::vec2(8.0, 3.0);
    });
}
