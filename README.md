# comr

远程串口工具：把现场机上的串口，通过局域网临时接管到开发机。
一个 exe 两端都用 —— 现场机跑 agent 独占真实串口，开发机跑 GUI/命令行收发，或桥接到本机 com0com 虚拟口，让只认 `COMx` 的本地程序直接打开。

```
现场机                         局域网                    开发机
┌─────────────┐          ┌──────────────┐         ┌─────────────────────┐
│ 串口设备    │<--串口-->│ comr agent   │<--TCP-->│ comr gui / open      │
│（被业务程序 │          │ 独占 COM8    │  +token │ comr bridge          │
│  独占）     │          │ 录流 JSONL   │         │  ↓                   │
└─────────────┘          └──────────────┘         │ 本地虚拟口 COM22     │
                                                  │ （调试程序直接打开）│
                                                  └─────────────────────┘
```

详细用法、参数表与常见问题见 [docs/使用手册.md](docs/使用手册.md)。

## 功能

| 子命令 | 在哪跑 | 作用 |
|---|---|---|
| `agent` | 现场机 | 独占串口，对局域网提供 TCP 透传，JSONL 录流；`--tray` 托盘常驻 |
| `gui`（无参数双击同效） | 两端 | 「本机服务」启 agent；「远程调试」界面收发 / 一键桥接本地虚拟口 |
| `open` | 开发机 | 命令行交互收发（HEX/文本、Ping RTT、统计） |
| `bridge` | 开发机 | 把远端串口桥到本地 com0com 虚拟口，供本地程序直接打开 |
| `ports` | 任意 | 列出本机串口及适配器信息 |

- 协议：`[u32 LE 载荷长度][u8 类型][载荷]`，口令（`COMR_TOKEN`）鉴权，单客户端独占串口。
- 读写各走独立任务 + 通道，业务循环只 `select` 通道 —— 避免 `select!` 取消打断半帧导致流错位。
- 桥接对下游采用「读不动就丢弃并累计」策略：本地程序没打开或没在读时丢块，桥接不断，程序打开后自动恢复。

## 构建

前置：Rust stable（MSVC 工具链）+ Windows SDK。

```bash
cargo build --release
```

产物只有 `target/release/comr.exe`（`deps/`、`build/` 等中间产物不用拷）。

小内存机器可关 LTO 并限并行：

```bash
CARGO_TARGET_DIR=target-fix CARGO_PROFILE_RELEASE_LTO=false cargo build --release -j 2
cargo test --release      # 单测（协议帧、HEX/转义解析、端口名规范化等）
```

`.cargo/config.toml` 固定了 MSVC 链接器绝对路径，防止 Git Bash 里 coreutils 的 `link.exe` 抢在前面；换机器需改成自己的 VS 路径。

## 发布

改 `Cargo.toml` 的 `version` 并提交推送后：

```bash
./release.sh              # 构建 + 打包 + 创建 GitHub Release 并上传附件
./release.sh --draft      # 先建草稿
./release.sh --skip-build # 复用已有产物
DRY_RUN=1 ./release.sh    # 只打包，不调用 API
```

脚本要求工作区干净且本地 `main` 与 `origin/main` 一致；GitHub 凭据取 `GITHUB_TOKEN` 或本机 credential manager；需要代理时设 `COMR_PROXY`（如 `http://127.0.0.1:7897`）。产物在 `dist/`，不进版本库。

## 运行

```bat
set COMR_TOKEN=你的口令
comr.exe agent --port COM8          :: 现场机
comr.exe                            :: 开发机，双击进界面
comr.exe open 192.168.1.10:7001     :: 命令行交互
comr.exe bridge --auto-vport 192.168.1.10:7001
```

桥接时本地程序要打开的是**状态行提示的 user 端口**，不是 comr 占用的那一端；com0com 一对口两端不能同时打开。

## 安全与边界

- 口令只从环境变量 `COMR_TOKEN` 读，**不落盘**；`%APPDATA%\comr\gui.json` 只存上次目标、页签和宏。
- 局域网明文 TCP + 口令鉴权，不要暴露到公网；跨网段走 VPN。
- 不修改现场业务程序、不装过滤驱动，只做「接管式」临时调试；调试结束停服务即释放串口。

## 目录结构

```
src/
  main.rs      子命令入口（界面命令在主线程跑 winit 事件循环）
  agent.rs     agent 端：串口独占、TCP 会话、托盘、统计
  client.rs    命令行交互端
  bridge.rs    桥接：远端串口 ↔ 本地 com0com 虚拟口
  gui.rs       egui 界面（本机服务 / 远程调试两页）
  proto.rs     帧协议与独立读写任务
  serial.rs    串口线程（读块、写队列、超时丢弃）
  vport.rs     com0com 端口对创建/复用/删除
  ports.rs     本机串口枚举
  record.rs    JSONL 录流
  tray.rs      托盘模式
docs/使用手册.md   部署、参数、排错
tools/com0com/     随附的 com0com 3.0 安装包（桥接前置）
```

## 友情链接

- [LINUX DO](https://linux.do)：真诚、友善、团结、专业，共建你我引以为荣之社区。Bambao 的很多反馈和建议都来自这里，感谢佬友们。
