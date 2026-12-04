use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{bail, Context};
use clap::Args;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::TcpStream;
use tokio::sync::mpsc;

use crate::proto::{self, ErrorMsg, HelloOk, Stat};
use crate::record::hex_str;

/// 已鉴权的链路：读写两半 + agent 自报的串口信息。
pub struct Connection {
    pub rd: OwnedReadHalf,
    pub wr: OwnedWriteHalf,
    pub hello: HelloOk,
}

/// 建立连接并完成 HELLO 鉴权。target 形如 COM3@host:port 或仅 host:port。
pub async fn connect(target: &str, token: &str) -> anyhow::Result<Connection> {
    let addr = target
        .rsplit_once('@')
        .map(|(_, addr)| addr)
        .unwrap_or(target)
        .trim();
    let mut stream = tokio::time::timeout(Duration::from_secs(5), TcpStream::connect(addr))
        .await
        .map_err(|_| anyhow::anyhow!("连接 {addr} 超时"))?
        .with_context(|| format!("连接 {addr} 失败"))?;
    stream.set_nodelay(true).ok();

    proto::write_frame(&mut stream, proto::KIND_HELLO, token.trim().as_bytes()).await?;
    let frame = tokio::time::timeout(Duration::from_secs(10), proto::read_frame(&mut stream))
        .await
        .map_err(|_| anyhow::anyhow!("等待 agent 响应超时"))??
        .context("连接被 agent 关闭")?;
    let hello: HelloOk = match frame.kind {
        proto::KIND_HELLO_OK => {
            serde_json::from_slice(&frame.payload).context("解析 HELLO_OK 失败")?
        }
        proto::KIND_ERROR => {
            let err: ErrorMsg = serde_json::from_slice(&frame.payload).unwrap_or_else(|_| {
                ErrorMsg {
                    code: "UNKNOWN".to_string(),
                    message: String::from_utf8_lossy(&frame.payload).into_owned(),
                }
            });
            bail!("agent 拒绝连接：[{}] {}", err.code, err.message);
        }
        other => bail!("agent 返回了意外的首帧类型 {other}"),
    };
    let (rd, wr) = stream.into_split();
    Ok(Connection { rd, wr, hello })
}

#[derive(Args)]
pub struct OpenArgs {
    /// 目标：COM3@192.168.1.10:7001（串口名仅用于显示）
    pub target: String,
    /// 从该环境变量读取访问 token
    #[arg(long, default_value = "COMR_TOKEN")]
    pub token_env: String,
    /// 不逐块打印收到的数据（只看统计时用）
    #[arg(long)]
    pub quiet: bool,
}

pub async fn run(args: OpenArgs) -> anyhow::Result<()> {
    let label = args
        .target
        .split_once('@')
        .map(|(label, _)| label.to_string())
        .unwrap_or_else(|| args.target.clone());
    let token = std::env::var(&args.token_env)
        .with_context(|| format!("环境变量 {} 未设置（访问口令）", args.token_env))?;

    let conn = connect(&args.target, &token).await?;
    let hello = conn.hello;
    let (rd, wr) = (conn.rd, conn.wr);

    let parity = match hello.parity.as_str() {
        "odd" => 'O',
        "even" => 'E',
        _ => 'N',
    };
    println!(
        "已连接 {label} → 远端串口 {} @ {} {}{}{}, 流控 {}",
        hello.port, hello.baud, hello.data_bits, parity, hello.stop_bits, hello.flow
    );
    if let Some(adapter) = &hello.adapter {
        println!("适配器: {adapter}");
    }
    if let Some(record_file) = &hello.record_file {
        println!("远端录流: {record_file}");
    }
    println!("输入 h 查看命令");

    let (cmd_tx, mut cmd_rx) = mpsc::channel::<String>(64);
    tokio::spawn(async move {
        let mut lines = BufReader::new(tokio::io::stdin()).lines();
        loop {
            match lines.next_line().await {
                Ok(Some(line)) => {
                    if cmd_tx.send(line).await.is_err() {
                        break;
                    }
                }
                _ => break,
            }
        }
    });

    let mut tx_bytes: u64 = 0;
    let mut rx_bytes: u64 = 0;
    let mut ping_seq: u64 = 0;
    let mut pending_pings: HashMap<u64, Instant> = HashMap::new();
    let mut last_stat: Option<Stat> = None;

    let (frame_tx, mut frame_rx) = mpsc::unbounded_channel::<proto::FrameItem>();
    proto::spawn_reader(rd, frame_tx);
    let (net_tx, net_rx) = mpsc::channel::<(u8, Vec<u8>)>(64);
    let writer = proto::spawn_writer(wr, net_rx);

    loop {
        tokio::select! {
            item = frame_rx.recv() => {
                let frame = match item {
                    Some(Ok(Some(frame))) => frame,
                    Some(Ok(None)) | None => {
                        println!("agent 已断开");
                        break;
                    }
                    Some(Err(e)) => return Err(e),
                };
                match frame.kind {
                    proto::KIND_DATA => {
                        rx_bytes += frame.payload.len() as u64;
                        if !args.quiet {
                            print_chunk("RX", &frame.payload);
                        }
                    }
                    proto::KIND_STAT => {
                        last_stat = serde_json::from_slice(&frame.payload).ok();
                    }
                    proto::KIND_PONG => {
                        if frame.payload.len() == 8 {
                            let seq = u64::from_le_bytes(frame.payload.try_into().unwrap());
                            if let Some(t0) = pending_pings.remove(&seq) {
                                println!(
                                    "pong #{seq}  RTT {:.1} ms",
                                    t0.elapsed().as_secs_f64() * 1000.0
                                );
                            }
                        }
                    }
                    proto::KIND_ERROR => {
                        let err: ErrorMsg = serde_json::from_slice(&frame.payload)
                            .unwrap_or_else(|_| ErrorMsg {
                                code: "UNKNOWN".to_string(),
                                message: String::from_utf8_lossy(&frame.payload).into_owned(),
                            });
                        println!("agent 错误：[{}] {}", err.code, err.message);
                        break;
                    }
                    _ => {}
                }
            }
            Some(line) = cmd_rx.recv() => {
                let line = line.trim().to_string();
                if line.is_empty() {
                    continue;
                }
                let (verb, rest) = match line.split_once(char::is_whitespace) {
                    Some((verb, rest)) => (verb, rest.trim()),
                    None => (line.as_str(), ""),
                };
                match verb {
                    "s" | "send" => match parse_hex(rest) {
                        Ok(bytes) if bytes.is_empty() => println!("没有可发送的字节"),
                        Ok(bytes) => {
                            if net_tx
                                .send((proto::KIND_DATA, bytes.clone()))
                                .await
                                .is_err()
                            {
                                println!("连接已断开");
                                break;
                            }
                            tx_bytes += bytes.len() as u64;
                            print_chunk("TX", &bytes);
                        }
                        Err(e) => println!("十六进制格式错误：{e}"),
                    },
                    "t" | "text" => {
                        let bytes = parse_text_escapes(rest);
                        if bytes.is_empty() {
                            println!("没有可发送的内容");
                            continue;
                        }
                        if net_tx
                            .send((proto::KIND_DATA, bytes.clone()))
                            .await
                            .is_err()
                        {
                            println!("连接已断开");
                            break;
                        }
                        tx_bytes += bytes.len() as u64;
                        print_chunk("TX", &bytes);
                    }
                    "p" | "ping" => {
                        ping_seq += 1;
                        pending_pings.insert(ping_seq, Instant::now());
                        if net_tx
                            .send((proto::KIND_PING, ping_seq.to_le_bytes().to_vec()))
                            .await
                            .is_err()
                        {
                            println!("连接已断开");
                            break;
                        }
                    }
                    "st" | "stat" => {
                        println!("本地: 收 {rx_bytes} B / 发 {tx_bytes} B");
                        match &last_stat {
                            Some(stat) => println!(
                                "agent: 收 {} B ({} 块) / 发 {} B ({} 块)，运行 {:.1}s",
                                stat.rx_bytes,
                                stat.rx_chunks,
                                stat.tx_bytes,
                                stat.tx_chunks,
                                stat.uptime_ms as f64 / 1000.0
                            ),
                            None => println!("agent: 尚未收到统计"),
                        }
                    }
                    "h" | "help" | "?" => print_help(),
                    "q" | "quit" | "exit" => {
                        println!("退出");
                        break;
                    }
                    other => println!("未知命令：{other}（输入 h 查看帮助）"),
                }
            }
            _ = tokio::signal::ctrl_c() => {
                println!("退出");
                break;
            }
        }
    }

    drop(net_tx);
    let _ = tokio::time::timeout(Duration::from_secs(1), writer).await;
    Ok(())
}

fn print_chunk(dir: &str, bytes: &[u8]) {
    const MAX_SHOWN: usize = 64;
    let shown = &bytes[..bytes.len().min(MAX_SHOWN)];
    let ascii: String = shown
        .iter()
        .map(|&b| if (0x20..=0x7e).contains(&b) { b as char } else { '.' })
        .collect();
    let more = if bytes.len() > MAX_SHOWN {
        format!(" ...(+{})", bytes.len() - MAX_SHOWN)
    } else {
        String::new()
    };
    println!(
        "[{}] {:>2} {:>5}B  {}{}  |{}|",
        chrono::Local::now().format("%H:%M:%S%.3f"),
        dir,
        bytes.len(),
        hex_str(shown),
        more,
        ascii
    );
}

fn print_help() {
    println!(
        "命令：\n  \
         s <hex>    发送十六进制字节，如 s 02 30 31 03\n  \
         t <text>   发送文本，支持 \\r \\n \\t \\xNN 转义\n  \
         p          测链路 RTT\n  \
         st         查看统计（本地 + agent）\n  \
         h          帮助\n  \
         q          退出"
    );
}

/// 解析十六进制串：允许空格、逗号、下划线和 0x 前缀。
pub fn parse_hex(input: &str) -> Result<Vec<u8>, String> {
    let cleaned: String = input
        .chars()
        .filter(|c| !c.is_whitespace() && *c != ',')
        .collect();
    let cleaned = cleaned.replace("0x", "").replace("0X", "").replace('_', "");
    if !cleaned.is_ascii() {
        return Err("包含非 ASCII 字符".to_string());
    }
    if cleaned.len() % 2 != 0 {
        return Err("十六进制字符数为奇数".to_string());
    }
    let mut out = Vec::with_capacity(cleaned.len() / 2);
    for i in (0..cleaned.len()).step_by(2) {
        let pair = &cleaned[i..i + 2];
        let byte = u8::from_str_radix(pair, 16).map_err(|_| format!("非法字节：{pair}"))?;
        out.push(byte);
    }
    Ok(out)
}

/// 解析文本转义：\\r \\n \\t \\0 \\\\ \\xNN，其余原样输出（含 UTF-8）。
pub fn parse_text_escapes(input: &str) -> Vec<u8> {
    let mut out = Vec::new();
    let mut chars = input.chars();
    while let Some(c) = chars.next() {
        if c != '\\' {
            let mut buf = [0u8; 4];
            out.extend_from_slice(c.encode_utf8(&mut buf).as_bytes());
            continue;
        }
        match chars.next() {
            Some('r') => out.push(b'\r'),
            Some('n') => out.push(b'\n'),
            Some('t') => out.push(b'\t'),
            Some('0') => out.push(0),
            Some('\\') => out.push(b'\\'),
            Some('x') | Some('X') => {
                let h1 = chars.next();
                let h2 = chars.next();
                let push_raw = |out: &mut Vec<u8>, a: Option<char>, b: Option<char>| {
                    out.extend_from_slice(b"\\x");
                    let mut buf = [0u8; 4];
                    if let Some(a) = a {
                        out.extend_from_slice(a.encode_utf8(&mut buf).as_bytes());
                    }
                    if let Some(b) = b {
                        out.extend_from_slice(b.encode_utf8(&mut buf).as_bytes());
                    }
                };
                match (h1, h2) {
                    (Some(a), Some(b)) => match u8::from_str_radix(&format!("{a}{b}"), 16) {
                        Ok(byte) => out.push(byte),
                        Err(_) => push_raw(&mut out, Some(a), Some(b)),
                    },
                    _ => push_raw(&mut out, h1, h2),
                }
            }
            Some(other) => {
                out.push(b'\\');
                let mut buf = [0u8; 4];
                out.extend_from_slice(other.encode_utf8(&mut buf).as_bytes());
            }
            None => out.push(b'\\'),
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_parsing() {
        assert_eq!(parse_hex("02 30 31").unwrap(), vec![0x02, 0x30, 0x31]);
        assert_eq!(parse_hex("0x02,0x30").unwrap(), vec![0x02, 0x30]);
        assert_eq!(parse_hex("DE_AD").unwrap(), vec![0xde, 0xad]);
        assert!(parse_hex("0 1 2").is_err());
        assert!(parse_hex("zz").is_err());
        assert!(parse_hex("中文").is_err());
    }

    #[test]
    fn text_escapes() {
        assert_eq!(parse_text_escapes("ab\\r\\n"), b"ab\r\n".to_vec());
        assert_eq!(parse_text_escapes("\\x41\\x42"), b"AB".to_vec());
        assert_eq!(parse_text_escapes("a\\\\b"), b"a\\b".to_vec());
        assert_eq!(parse_text_escapes("\\x4"), b"\\x4".to_vec());
        assert_eq!(parse_text_escapes("重量"), "重量".as_bytes().to_vec());
    }
}
