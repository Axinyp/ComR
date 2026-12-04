use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

use anyhow::{bail, Context};

/// 自动虚拟口的分配结果：一端给桥接，一端给本地程序。
pub struct LocalVPort {
    pub bridge_port: String,
    pub user_port: String,
    /// setupc 的端口对编号（remove <n> 用），如 CNCA2/CNCB2 对应 "2"
    pub dev_id: String,
    pub created: bool,
}

struct Pair {
    a_dev: String,
    a_name: Option<String>,
    b_dev: String,
    b_name: Option<String>,
}

/// 找 setupc.exe：com0com 3.x 安装后自带（管理工具，不是驱动）。
pub fn find_setupc() -> Option<PathBuf> {
    let mut candidates: Vec<PathBuf> = Vec::new();
    if let Ok(p) = std::env::var("COMR_SETUPC") {
        candidates.push(PathBuf::from(p));
    }
    if let Ok(exe) = std::env::current_exe() {
        if let Some(dir) = exe.parent() {
            candidates.push(dir.join("com0com").join("setupc.exe"));
            candidates.push(dir.join("tools").join("com0com").join("setupc.exe"));
            candidates.push(dir.join("tools").join("com0com").join("pkg").join("setupc.exe"));
            if let Some(root) = dir.parent().and_then(|p| p.parent()) {
                candidates.push(root.join("tools").join("com0com").join("pkg").join("setupc.exe"));
                candidates.push(root.join("tools").join("com0com").join("setupc.exe"));
            }
        }
    }
    candidates.push(PathBuf::from(r"C:\Program Files (x86)\com0com\setupc.exe"));
    candidates.push(PathBuf::from(r"C:\Program Files\com0com\setupc.exe"));
    candidates.into_iter().find(|p| p.is_file())
}

/// 优先复用已有的一对 COM 命名虚拟口；没有则用 setupc 新建一对。
/// `user_port` 指定本地程序要用的口（如 COM30）；None 表示自动。
/// 注意：新建/删除端口对需要管理员权限；复用已有口不需要。
pub fn ensure_pair(user_port: Option<&str>) -> anyhow::Result<LocalVPort> {
    let wanted = match user_port.map(str::trim).filter(|s| !s.is_empty()) {
        Some(raw) => Some(normalize_com_name(raw)?),
        None => None,
    };
    let setupc = find_setupc();

    if let Some(sc) = &setupc {
        if let Ok(pairs) = list_pairs(sc) {
            if let Some(vp) = reuse_pair(&pairs, wanted.as_deref()) {
                return Ok(vp);
            }
            if let Some(w) = &wanted {
                let named_but_unusable = pairs.iter().any(|p| {
                    (name_eq(&p.a_name, w) || name_eq(&p.b_name, w))
                        && !(p.a_name.as_deref().is_some_and(is_com_name)
                            && p.b_name.as_deref().is_some_and(is_com_name))
                });
                if named_but_unusable {
                    bail!(
                        "{w} 已经是 com0com 端口对的一端，但另一端没有命名（PortName=-）。\n\
                         处理：用 com0com 的 Setup 工具给这一对两端都起 COM 名，或在 comr 里换一个口名。"
                    );
                }
            }
        }
    }

    let sc = setupc.context(
        "未找到 com0com 的 setupc.exe，无法自动创建虚拟串口。\n\
         处理：① 把 com0com 安装目录（含 setupc.exe）放到 comr.exe 同级的 com0com\\ 目录，\n\
         或 ② 用 com0com 的 Setup 图形工具手工创建一对 COMx/COMy 端口，comr 会自动复用。",
    )?;

    let (bridge_name, user_name) = match &wanted {
        Some(user) => {
            let n = com_number(user).unwrap_or(0);
            let partner = pick_partner_number(&sc, n)?;
            (format!("COM{partner}"), user.clone())
        }
        None => {
            let (n1, n2) = pick_free_numbers(&sc)?;
            (format!("COM{n1}"), format!("COM{n2}"))
        }
    };

    let bridge_arg = format!("PortName={bridge_name}");
    let user_arg = format!("PortName={user_name}");
    let out = run_with_timeout(
        &sc,
        &["install", bridge_arg.as_str(), user_arg.as_str()],
        Duration::from_secs(15),
    )?;
    // 个别驱动版本 install 成功也会返回非 0（并打印 "Reboot required."），
    // 有的环境还会卡住不返回；一律以「列表里出现了这一对」为准。
    let listed = list_pairs(&sc).ok();
    let made = listed.as_ref().is_some_and(|pairs| {
        pairs
            .iter()
            .any(|p| name_eq(&p.a_name, &bridge_name) || name_eq(&p.b_name, &bridge_name))
    });
    if !out.success && !made {
        let stderr = out.stderr.trim().to_string();
        let msg = if stderr.is_empty() {
            out.stdout.trim().to_string()
        } else {
            stderr
        };
        let hint = if out.timed_out {
            "（setupc 超过 15 秒未返回，可能被权限或重启提示挡住）"
        } else if msg.contains("Access") || msg.contains("拒绝") {
            "（创建端口对需要管理员权限，请以管理员身份运行）"
        } else if wanted.is_some() {
            "（该 COM 名可能已被其他设备占用，换一个口名试试）"
        } else {
            ""
        };
        bail!("创建虚拟串口对 {bridge_name}/{user_name} 失败：{msg}{hint}");
    }

    // install 不回显编号，回读列表按端口名找到刚建的那一对
    let dev_id = listed
        .and_then(|pairs| {
            pairs.into_iter().find(|p| {
                name_eq(&p.a_name, &bridge_name) || name_eq(&p.b_name, &bridge_name)
            })
        })
        .map(|p| pair_number(&p.a_dev))
        .filter(|n| !n.is_empty())
        .unwrap_or_default();

    // 新端口要等 PnP 注册完才能被程序打开；接口出现前写入会一直 0 字节
    wait_ports_ready(&[bridge_name.clone(), user_name.clone()]);

    Ok(LocalVPort {
        bridge_port: bridge_name,
        user_port: user_name,
        dev_id,
        created: true,
    })
}

fn reuse_pair(pairs: &[Pair], wanted: Option<&str>) -> Option<LocalVPort> {
    for p in pairs {
        let (Some(a), Some(b)) = (&p.a_name, &p.b_name) else {
            continue;
        };
        if !is_com_name(a) || !is_com_name(b) {
            continue;
        }
        let matched = match wanted {
            None => true,
            Some(w) => a.eq_ignore_ascii_case(w) || b.eq_ignore_ascii_case(w),
        };
        if !matched {
            continue;
        }
        // 用户点名的一端要作为本机程序用的口，另一端留给桥接
        let (bridge_port, user_port) = match wanted {
            Some(w) if a.eq_ignore_ascii_case(w) => (b.clone(), a.clone()),
            _ => (a.clone(), b.clone()),
        };
        return Some(LocalVPort {
            bridge_port,
            user_port,
            dev_id: pair_number(&p.a_dev),
            created: false,
        });
    }
    None
}

fn name_eq(name: &Option<String>, want: &str) -> bool {
    name.as_deref()
        .is_some_and(|n| n.eq_ignore_ascii_case(want))
}

/// 用户填的名字归一成 COM<数字>；不接受 COM# 这类未编号写法。
fn normalize_com_name(raw: &str) -> anyhow::Result<String> {
    let upper = raw.trim().to_ascii_uppercase();
    let digits = upper.strip_prefix("COM").unwrap_or(&upper);
    if digits.is_empty() || !digits.chars().all(|c| c.is_ascii_digit()) {
        bail!("本机口要写成 COM22 这样的名字（收到 {raw:?}）");
    }
    let n: u32 = digits.parse().map_err(|_| anyhow::anyhow!("端口号过大：{raw}"))?;
    if n == 0 || n > 255 {
        bail!("端口号要在 COM1~COM255 之间（收到 {raw}）");
    }
    Ok(format!("COM{n}"))
}

struct CmdOut {
    success: bool,
    timed_out: bool,
    stdout: String,
    stderr: String,
}

/// 跑 setupc 并限时等待：个别环境下 install 会卡住不返回，不能无限阻塞调用方。
fn run_with_timeout(sc: &Path, args: &[&str], limit: Duration) -> anyhow::Result<CmdOut> {
    let mut child = Command::new(sc)
        .current_dir(sc.parent().unwrap_or(Path::new(".")))
        .args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .with_context(|| format!("执行 {} 失败", sc.display()))?;
    let deadline = Instant::now() + limit;
    loop {
        if let Some(status) = child.try_wait()? {
            let mut stdout = String::new();
            let mut stderr = String::new();
            if let Some(mut o) = child.stdout.take() {
                let _ = o.read_to_string(&mut stdout);
            }
            if let Some(mut e) = child.stderr.take() {
                let _ = e.read_to_string(&mut stderr);
            }
            return Ok(CmdOut {
                success: status.success(),
                timed_out: false,
                stdout,
                stderr,
            });
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Ok(CmdOut {
                success: false,
                timed_out: true,
                stdout: String::new(),
                stderr: String::new(),
            });
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// 给指定的本机口号挑一个空闲的对端口号。
fn pick_partner_number(setupc: &Path, own: u32) -> anyhow::Result<u32> {
    let used = used_numbers(setupc);
    let mut n = if own >= 250 { 1 } else { own + 1 };
    let mut tries = 0;
    while used.contains(&n) || n == own {
        n = if n >= 250 { 1 } else { n + 1 };
        tries += 1;
        if tries > 250 {
            bail!("找不到空闲的 COM 端口号做配对");
        }
    }
    Ok(n)
}

fn used_numbers(setupc: &Path) -> Vec<u32> {
    let mut used: Vec<u32> = Vec::new();
    if let Ok(pairs) = list_pairs(setupc) {
        for p in pairs {
            for name in [p.a_name, p.b_name].into_iter().flatten() {
                if let Some(n) = com_number(&name) {
                    used.push(n);
                }
            }
        }
    }
    if let Ok(ports) = serialport::available_ports() {
        for p in ports {
            if let Some(n) = com_number(&p.port_name) {
                used.push(n);
            }
        }
    }
    used.sort_unstable();
    used.dedup();
    used
}

/// 删除一对虚拟口（setupc remove <n>）。只在本次新建时调用；复用别人的口不删。
pub fn remove_pair(dev_id: &str) -> anyhow::Result<()> {
    let sc = find_setupc().context("未找到 setupc.exe，无法删除虚拟串口对")?;
    let out = Command::new(&sc)
        .current_dir(sc.parent().unwrap_or(Path::new(".")))
        .arg("remove")
        .arg(dev_id)
        .output()
        .with_context(|| format!("执行 {} remove 失败", sc.display()))?;
    if !out.status.success() {
        bail!(
            "删除虚拟串口对 {dev_id} 失败：{}",
            String::from_utf8_lossy(&out.stderr).trim()
        );
    }
    Ok(())
}

fn list_pairs(setupc: &Path) -> anyhow::Result<Vec<Pair>> {
    let out = Command::new(setupc)
        .current_dir(setupc.parent().unwrap_or(Path::new(".")))
        .arg("list")
        .output()
        .with_context(|| format!("执行 {} list 失败", setupc.display()))?;
    if !out.status.success() {
        bail!("setupc list 失败：{}", String::from_utf8_lossy(&out.stderr).trim());
    }
    let text = String::from_utf8_lossy(&out.stdout);
    let mut pairs: Vec<Pair> = Vec::new();
    for line in text.lines() {
        let token = line.split_whitespace().next().unwrap_or("");
        if !token.starts_with("CNC") {
            continue;
        }
        let name = parse_port_name(line);
        if token.starts_with("CNCA") {
            pairs.push(Pair {
                a_dev: token.to_string(),
                a_name: name,
                b_dev: String::new(),
                b_name: None,
            });
        } else if let Some(p) = pairs.last_mut() {
            p.b_dev = token.to_string();
            p.b_name = name;
        }
    }
    Ok(pairs)
}

fn parse_port_name(line: &str) -> Option<String> {
    for part in line.split_whitespace().skip(1) {
        if let Some(v) = part.strip_prefix("PortName=") {
            let v = v.split(',').next().unwrap_or(v);
            if !v.is_empty() && v != "-" {
                return Some(v.to_string());
            }
        }
    }
    None
}

fn is_com_name(name: &str) -> bool {
    let upper = name.to_ascii_uppercase();
    upper
        .strip_prefix("COM")
        .map(|n| !n.is_empty() && n.chars().all(|c| c.is_ascii_digit()))
        .unwrap_or(false)
}

fn pick_free_numbers(setupc: &Path) -> anyhow::Result<(u32, u32)> {
    let used = used_numbers(setupc);
    let mut n = 21u32;
    loop {
        if !used.contains(&n) && !used.contains(&(n + 1)) {
            return Ok((n, n + 1));
        }
        n += 2;
        if n > 250 {
            bail!("找不到空闲的 COM 端口号");
        }
    }
}

fn com_number(name: &str) -> Option<u32> {
    name.trim_start_matches("\\\\.\\")
        .to_ascii_uppercase()
        .strip_prefix("COM")
        .and_then(|n| n.parse::<u32>().ok())
}

/// CNCA2 / CNCB2 → "2"
fn pair_number(dev: &str) -> String {
    dev.trim_start_matches("CNC")
        .trim_start_matches(['A', 'B'])
        .to_string()
}

/// 等指定端口出现在系统端口列表里，最多等约 8 秒。
fn wait_ports_ready(names: &[String]) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(8);
    loop {
        let present = serialport::available_ports()
            .map(|ports| {
                names.iter().all(|want| {
                    ports
                        .iter()
                        .any(|p| p.port_name.eq_ignore_ascii_case(want))
                })
            })
            .unwrap_or(false);
        if present || std::time::Instant::now() >= deadline {
            return;
        }
        std::thread::sleep(std::time::Duration::from_millis(200));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn com_name_check() {
        assert!(is_com_name("COM21"));
        assert!(is_com_name("com7"));
        assert!(!is_com_name("COM#"));
        assert!(!is_com_name("CNCA0"));
        assert!(!is_com_name("COM"));
    }

    #[test]
    fn number_parse() {
        assert_eq!(com_number("COM21"), Some(21));
        assert_eq!(com_number("\\\\.\\com7"), Some(7));
        assert_eq!(com_number("CNCB0"), None);
    }

    #[test]
    fn com_name_normalize() {
        assert_eq!(normalize_com_name("COM22").unwrap(), "COM22");
        assert_eq!(normalize_com_name("com7").unwrap(), "COM7");
        assert_eq!(normalize_com_name("30").unwrap(), "COM30");
        assert!(normalize_com_name("COM#").is_err());
        assert!(normalize_com_name("COM").is_err());
        assert!(normalize_com_name("COM0").is_err());
        assert!(normalize_com_name("COM999").is_err());
    }

    #[test]
    fn pair_number_parse() {
        assert_eq!(pair_number("CNCA2"), "2");
        assert_eq!(pair_number("CNCB10"), "10");
    }

    #[test]
    fn port_name_parse() {
        assert_eq!(
            parse_port_name("       CNCA2 PortName=COM21"),
            Some("COM21".to_string())
        );
        assert_eq!(parse_port_name("       CNCB0 PortName=-"), None);
        assert_eq!(
            parse_port_name("       CNCA1 PortName=COM#,RealPortName=COM8"),
            Some("COM#".to_string())
        );
    }
}
