use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

/// 帧类型：HELLO 携带 token；DATA 双向透传字节；STAT 每秒统计。
pub const KIND_HELLO: u8 = 1;
pub const KIND_HELLO_OK: u8 = 2;
pub const KIND_DATA: u8 = 3;
pub const KIND_STAT: u8 = 4;
pub const KIND_PING: u8 = 5;
pub const KIND_PONG: u8 = 6;
pub const KIND_ERROR: u8 = 7;

pub const MAX_PAYLOAD: usize = 64 * 1024;

/// 线上帧格式：[u32 LE 载荷长度][u8 类型][载荷]
pub struct Frame {
    pub kind: u8,
    pub payload: Vec<u8>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct HelloOk {
    pub port: String,
    pub baud: u32,
    pub data_bits: u8,
    pub parity: String,
    pub stop_bits: String,
    pub flow: String,
    pub adapter: Option<String>,
    pub agent_version: String,
    pub started_at: String,
    pub record_file: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug)]
pub struct ErrorMsg {
    pub code: String,
    pub message: String,
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct Stat {
    pub rx_bytes: u64,
    pub tx_bytes: u64,
    pub rx_chunks: u64,
    pub tx_chunks: u64,
    pub uptime_ms: u64,
}

/// 读到对端关闭返回 Ok(None)。
pub async fn read_frame<R: AsyncRead + Unpin>(r: &mut R) -> anyhow::Result<Option<Frame>> {
    let mut len_buf = [0u8; 4];
    match r.read_exact(&mut len_buf).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e.into()),
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len > MAX_PAYLOAD {
        anyhow::bail!(
            "帧载荷过大：{len} 字节（上限 {MAX_PAYLOAD}）——字节流已错位或对端不是 comr agent（检查目标地址/端口与两端 exe 版本）"
        );
    }
    let mut kind = [0u8; 1];
    r.read_exact(&mut kind).await?;
    let mut payload = vec![0u8; len];
    r.read_exact(&mut payload).await?;
    Ok(Some(Frame {
        kind: kind[0],
        payload,
    }))
}

pub async fn write_frame<W: AsyncWrite + Unpin>(
    w: &mut W,
    kind: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    w.write_all(&(payload.len() as u32).to_le_bytes()).await?;
    w.write_all(&[kind]).await?;
    w.write_all(payload).await
}

/// 读帧结果：正常帧 / 对端关闭 / 协议或 IO 错误。
pub type FrameItem = anyhow::Result<Option<Frame>>;

/// 独立任务里持续读帧。read_frame 不是取消安全的，绝不能直接放进 select!
/// （被其他分支取消会在帧中间丢字节，之后整个字节流错位），
/// 读写统统改成独立任务，业务循环只对着通道 select。
pub fn spawn_reader<R>(
    mut rd: R,
    tx: tokio::sync::mpsc::UnboundedSender<FrameItem>,
) -> tokio::task::JoinHandle<()>
where
    R: AsyncRead + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        loop {
            let item = read_frame(&mut rd).await;
            let stop = !matches!(item, Ok(Some(_)));
            if tx.send(item).is_err() || stop {
                return;
            }
        }
    })
}

/// 独立任务里串行写帧，避免写一半被 select! 取消、对端读到残帧。
/// 调用方先 drop 发送端，任务会把队列里剩余帧写完再退出。
pub fn spawn_writer<W>(
    mut wr: W,
    mut rx: tokio::sync::mpsc::Receiver<(u8, Vec<u8>)>,
) -> tokio::task::JoinHandle<std::io::Result<()>>
where
    W: AsyncWrite + Unpin + Send + 'static,
{
    tokio::spawn(async move {
        while let Some((kind, payload)) = rx.recv().await {
            write_frame(&mut wr, kind, &payload).await?;
        }
        Ok(())
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frame_roundtrip() {
        let (mut client, mut server) = tokio::io::duplex(1024);
        write_frame(&mut client, KIND_DATA, b"hello").await.unwrap();
        write_frame(&mut client, KIND_PING, &7u64.to_le_bytes()).await.unwrap();
        drop(client);

        let f1 = read_frame(&mut server).await.unwrap().unwrap();
        assert_eq!(f1.kind, KIND_DATA);
        assert_eq!(f1.payload, b"hello");

        let f2 = read_frame(&mut server).await.unwrap().unwrap();
        assert_eq!(f2.kind, KIND_PING);
        assert_eq!(u64::from_le_bytes(f2.payload.try_into().unwrap()), 7);

        assert!(read_frame(&mut server).await.unwrap().is_none());
    }

    #[tokio::test]
    async fn reader_task_forwards_then_closes() {
        let (a, mut b) = tokio::io::duplex(1024);
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        spawn_reader(a, tx);
        write_frame(&mut b, KIND_DATA, b"x").await.unwrap();
        drop(b);
        let f = rx.recv().await.unwrap().unwrap().unwrap();
        assert_eq!(f.kind, KIND_DATA);
        assert_eq!(f.payload, b"x");
        assert!(rx.recv().await.unwrap().unwrap().is_none());
    }

    #[tokio::test]
    async fn frame_empty_payload() {
        let (mut client, mut server) = tokio::io::duplex(64);
        write_frame(&mut client, KIND_PONG, &[]).await.unwrap();
        let f = read_frame(&mut server).await.unwrap().unwrap();
        assert_eq!(f.kind, KIND_PONG);
        assert!(f.payload.is_empty());
    }
}
