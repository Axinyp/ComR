use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use anyhow::bail;
use serialport::{DataBits, FlowControl, Parity, SerialPortType, StopBits};
use tokio::sync::{broadcast, mpsc};

use crate::agent::Stats;
use crate::record::Note;

#[derive(Debug, Clone)]
pub struct Settings {
    pub baud: u32,
    pub data_bits: u8,
    pub parity: String,
    pub stop_bits: String,
    pub flow: String,
}

impl Settings {
    pub fn from_args(args: &crate::agent::AgentArgs) -> anyhow::Result<Self> {
        Self::from_parts(
            args.baud,
            args.data_bits,
            &args.parity,
            &args.stop_bits,
            &args.flow,
        )
    }

    pub fn from_parts(
        baud: u32,
        data_bits: u8,
        parity: &str,
        stop_bits: &str,
        flow: &str,
    ) -> anyhow::Result<Self> {
        if !matches!(data_bits, 5..=8) {
            bail!("--data-bits 只能是 5/6/7/8");
        }
        if !matches!(parity, "none" | "odd" | "even") {
            bail!("--parity 只能是 none/odd/even");
        }
        if !matches!(stop_bits, "1" | "2") {
            bail!("--stop-bits 只能是 1 或 2");
        }
        if !matches!(flow, "none" | "hardware" | "software") {
            bail!("--flow 只能是 none/hardware/software");
        }
        Ok(Self {
            baud,
            data_bits,
            parity: parity.to_string(),
            stop_bits: stop_bits.to_string(),
            flow: flow.to_string(),
        })
    }

    pub fn describe(&self) -> String {
        format!(
            "{} {}{}{} 流控 {}",
            self.baud,
            self.data_bits,
            match self.parity.as_str() {
                "odd" => 'O',
                "even" => 'E',
                _ => 'N',
            },
            self.stop_bits,
            self.flow
        )
    }
}

/// 独占打开串口（Windows 下不带共享标志；被占用时返回带提示的错误）。
pub fn open_exclusive(name: &str, settings: &Settings) -> anyhow::Result<Box<dyn serialport::SerialPort>> {
    let data_bits = match settings.data_bits {
        5 => DataBits::Five,
        6 => DataBits::Six,
        7 => DataBits::Seven,
        _ => DataBits::Eight,
    };
    let parity = match settings.parity.as_str() {
        "odd" => Parity::Odd,
        "even" => Parity::Even,
        _ => Parity::None,
    };
    let stop_bits = if settings.stop_bits == "2" {
        StopBits::Two
    } else {
        StopBits::One
    };
    let flow = match settings.flow.as_str() {
        "hardware" => FlowControl::Hardware,
        "software" => FlowControl::Software,
        _ => FlowControl::None,
    };

    serialport::new(name, settings.baud)
        .data_bits(data_bits)
        .parity(parity)
        .stop_bits(stop_bits)
        .flow_control(flow)
        .timeout(Duration::from_millis(5))
        .open()
        .map_err(|e| {
            anyhow::anyhow!(
                "打开串口 {name} 失败：{e}\n\
                 排查：\n\
                 - 端口被占用：先停止占用串口的程序（如 POS 秤服务），再启动 agent\n\
                 - 端口名错误：用 `comr ports` 确认实际端口\n\
                 - 驱动缺失：检查 USB 转串口驱动是否安装"
            )
        })
}

pub fn adapter_desc(name: &str) -> Option<String> {
    let target = normalize(name);
    let ports = serialport::available_ports().ok()?;
    for p in ports {
        if normalize(&p.port_name) != target {
            continue;
        }
        return match p.port_type {
            SerialPortType::UsbPort(u) => {
                let mut parts = Vec::new();
                if let Some(m) = u.manufacturer {
                    parts.push(m);
                }
                if let Some(product) = u.product {
                    parts.push(product);
                }
                if parts.is_empty() {
                    parts.push(format!("USB {:04x}:{:04x}", u.vid, u.pid));
                }
                Some(parts.join(" "))
            }
            SerialPortType::PciPort => Some("PCI 串口".to_string()),
            SerialPortType::BluetoothPort => Some("蓝牙串口".to_string()),
            SerialPortType::Unknown => None,
        };
    }
    None
}

fn normalize(name: &str) -> String {
    name.trim_start_matches("\\\\.\\").to_ascii_uppercase()
}

/// 串口读写线程：本线程独占端口句柄，读到的数据广播出去，写队列里的数据落盘。
pub fn spawn_serial_thread(
    mut port: Box<dyn serialport::SerialPort>,
    rx_evt: broadcast::Sender<Vec<u8>>,
    mut write_queue: mpsc::Receiver<Vec<u8>>,
    stats: Arc<Stats>,
    alive: Arc<AtomicBool>,
    notes: mpsc::UnboundedSender<Note>,
) {
    std::thread::Builder::new()
        .name("comr-serial".to_string())
        .spawn(move || {
            let mut buf = [0u8; 4096];
            // 对端（本地调试程序）还没读时先进快速丢块模式，等某次写成功再恢复
            let mut peer_stalled = false;
            let mut last_stall_note: Option<std::time::Instant> = None;
            loop {
                while let Ok(chunk) = write_queue.try_recv() {
                    match write_chunk(&mut *port, &chunk, peer_stalled) {
                        Ok(()) => {
                            peer_stalled = false;
                            stats.tx_bytes.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                            stats.tx_chunks.fetch_add(1, Ordering::Relaxed);
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {
                            // 对端长时间不读（典型：桥接后本地程序还没打开虚拟口），
                            // 丢这一块继续跑，不能因为对端没准备好就把桥接/代理打死。
                            peer_stalled = true;
                            stats.tx_dropped.fetch_add(chunk.len() as u64, Ordering::Relaxed);
                            if last_stall_note
                                .map_or(true, |t: std::time::Instant| t.elapsed() > Duration::from_secs(5))
                            {
                                last_stall_note = Some(std::time::Instant::now());
                                let _ = notes.send(Note::new(
                                    "write_stall",
                                    Some(format!("对端未读取，丢弃 {} B", chunk.len())),
                                ));
                            }
                        }
                        Err(e) => {
                            fatal(&alive, &notes, e);
                            return;
                        }
                    }
                }
                match port.read(&mut buf) {
                    Ok(n) => {
                        stats.rx_bytes.fetch_add(n as u64, Ordering::Relaxed);
                        stats.rx_chunks.fetch_add(1, Ordering::Relaxed);
                        let _ = rx_evt.send(buf[..n].to_vec());
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {}
                    Err(e) => {
                        fatal(&alive, &notes, e);
                        return;
                    }
                }
                if write_queue.is_closed() {
                    return;
                }
            }
        })
        .expect("无法启动串口线程");
}

fn fatal(alive: &AtomicBool, notes: &mpsc::UnboundedSender<Note>, err: std::io::Error) {
    alive.store(false, Ordering::SeqCst);
    let _ = notes.send(Note::new("serial_error", Some(err.to_string())));
    eprintln!("串口读写出错，已停止：{err}");
}

/// 写完整块。serialport 的 timeout 同时作用于写（WriteTotalTimeoutConstant），
/// 短超时下 WriteFile 会只写一部分甚至返回 0，不能直接用 write_all。
/// 这里按剩余部分重试：正常时最多等约 3 秒，已知对端不读时只等约 100 ms
/// （避免对端长时间不读时每块都卡 3 秒）。
fn write_chunk(
    port: &mut dyn serialport::SerialPort,
    chunk: &[u8],
    peer_stalled: bool,
) -> std::io::Result<()> {
    let max_stalls = if peer_stalled { 20 } else { 600 };
    let mut off = 0;
    let mut stalls = 0;
    while off < chunk.len() {
        match port.write(&chunk[off..]) {
            Ok(0) => {
                stalls += 1;
                if stalls > max_stalls {
                    return Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "串口写超时（对端未及时读取）",
                    ));
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            Ok(n) => {
                off += n;
                stalls = 0;
            }
            Err(e) if e.kind() == std::io::ErrorKind::Interrupted => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalize_port_name() {
        assert_eq!(normalize("\\\\.\\com10"), "COM10");
        assert_eq!(normalize("COM3"), "COM3");
    }
}
