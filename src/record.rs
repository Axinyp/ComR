use std::fmt::Write as _;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

use anyhow::Context;
use chrono::{DateTime, Local};

use crate::serial::Settings;

/// 录流里穿插的事件记录（连接/断开/串口异常等）。
pub struct Note {
    pub event: String,
    pub detail: Option<String>,
}

impl Note {
    pub fn new(event: impl Into<String>, detail: Option<String>) -> Self {
        Self {
            event: event.into(),
            detail,
        }
    }
}

pub struct Recorder {
    w: BufWriter<File>,
    start: Instant,
}

impl Recorder {
    pub fn create(
        path: &Path,
        port: &str,
        settings: &Settings,
        adapter: Option<&str>,
        started_at: &DateTime<Local>,
        agent_version: &str,
        bind: &str,
    ) -> anyhow::Result<Self> {
        let file =
            File::create(path).with_context(|| format!("创建录流文件 {} 失败", path.display()))?;
        let mut w = BufWriter::new(file);
        let header = serde_json::json!({
            "kind": "hdr",
            "port": port,
            "baud": settings.baud,
            "data_bits": settings.data_bits,
            "parity": settings.parity,
            "stop_bits": settings.stop_bits,
            "flow": settings.flow,
            "adapter": adapter,
            "agent_version": agent_version,
            "bind": bind,
            "started_at": started_at.to_rfc3339(),
        });
        writeln!(w, "{header}")?;
        w.flush()?;
        Ok(Self {
            w,
            start: Instant::now(),
        })
    }

    pub fn data(&mut self, dir: &str, bytes: &[u8]) {
        let record = serde_json::json!({
            "t_ms": self.now_ms(),
            "dir": dir,
            "len": bytes.len(),
            "hex": hex_str(bytes),
        });
        let _ = writeln!(self.w, "{record}");
    }

    pub fn note(&mut self, note: &Note) {
        let record = serde_json::json!({
            "t_ms": self.now_ms(),
            "kind": "note",
            "event": note.event,
            "detail": note.detail,
        });
        let _ = writeln!(self.w, "{record}");
    }

    pub fn flush(&mut self) {
        let _ = self.w.flush();
    }

    fn now_ms(&self) -> f64 {
        self.start.elapsed().as_secs_f64() * 1000.0
    }
}

pub fn default_path(port: &str, started_at: &DateTime<Local>) -> PathBuf {
    let safe: String = port
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '_' })
        .collect();
    PathBuf::from(format!(
        "comr-{safe}-{}.jsonl",
        started_at.format("%Y%m%d-%H%M%S")
    ))
}

pub fn hex_str(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 3);
    for (i, b) in bytes.iter().enumerate() {
        if i > 0 {
            s.push(' ');
        }
        let _ = write!(s, "{b:02x}");
    }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hex_format() {
        assert_eq!(hex_str(&[0x02, 0x30, 0xff]), "02 30 ff");
        assert_eq!(hex_str(&[]), "");
    }

    #[test]
    fn default_path_is_filesystem_safe() {
        let ts = Local::now();
        let p = default_path("\\\\.\\COM10", &ts);
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        assert!(name.starts_with("comr-____COM10-"), "{name}");
        assert!(!name.contains('\\'));
    }
}
