use std::future::Future;
use std::marker::PhantomData;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use bincode::error::{DecodeError, EncodeError};
use thiserror::Error;
use tokio::runtime::Runtime;

static RT: OnceLock<Runtime> = OnceLock::new();

fn get_runtime() -> &'static Runtime {
    RT.get_or_init(|| {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap()
    })
}

async fn timeout_deadline<F: Future>(deadline: Instant, f: F) -> Option<F::Output> {
    let remaining = deadline.saturating_duration_since(Instant::now());
    tokio::time::timeout(remaining, f).await.ok()
}

/// LV framing over TcpStream: [1 byte type][4 bytes LE length][N bytes data].
/// Max message size: 4 GiB.
pub struct TcpFramingWrapper {
    stream: tokio::net::TcpStream,
    partial_read_timeout: Duration,
    write_timeout: Duration,

    read_length: Option<u32>,
    bytes_read: usize,
    pub last_read_tm: Instant,
}

#[derive(Debug, Error)]
pub enum ReadError {
    #[error("Read timeout with partial read")]
    IncompleteRead,
    #[error("Connection closed. Further usage of this channel is prohibited.")]
    ConnectionClosed,
    #[error("Unknown frame type")]
    InvalidFrameType,
    #[error("Message too long: buffer {buffer_len}, message {message_len}")]
    MessageTooLong { buffer_len: usize, message_len: u32 },
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
}

#[derive(Debug, Error)]
pub enum WriteError {
    #[error("Write timeout")]
    Timeout,
    #[error("Connection closed")]
    ConnectionClosed,
    #[error("Encode error: {0}")]
    EncodeError(#[from] EncodeError),
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
}

// Reserved for future frame types
#[repr(u8)]
enum FrameType {
    Message = 0,
}

impl TryFrom<u8> for FrameType {
    type Error = ();
    fn try_from(v: u8) -> Result<Self, Self::Error> {
        match v {
            0 => Ok(FrameType::Message),
            _ => Err(()),
        }
    }
}

impl TcpFramingWrapper {
    pub fn new(stream: tokio::net::TcpStream, write_timeout: Duration, partial_read_timeout: Duration) -> Self {
        stream.set_nodelay(true).unwrap();
        TcpFramingWrapper {
            stream,
            partial_read_timeout,
            write_timeout,
            read_length: None,
            bytes_read: 0,
            last_read_tm: Instant::now(),
        }
    }

    pub async fn write_lv(&mut self, buf: &[u8]) -> Result<(), WriteError> {
        let len = (buf.len() as u32).to_le_bytes();
        self.write_all(&[FrameType::Message as u8, len[0], len[1], len[2], len[3]]).await?;
        if !buf.is_empty() {
            self.write_all(buf).await?;
        }
        Ok(())
    }

    async fn write_all(&self, mut buf: &[u8]) -> Result<(), WriteError> {
        let deadline = Instant::now() + self.write_timeout;
        loop {
            if timeout_deadline(deadline, self.stream.writable()).await.is_none() {
                return Err(WriteError::Timeout);
            }
            match self.stream.try_write(buf) {
                Ok(n) if n == buf.len() => return Ok(()),
                Ok(n) => buf = &buf[n..],
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => return Err(WriteError::ConnectionClosed),
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
                Err(e) => return Err(e.into()),
            }
        }
    }

    /// Poll up to `dur` for a complete frame. Returns `Ok(None)` on soft timeout (nothing was read).
    pub async fn poll_read_lv<'a>(&mut self, buf: &'a mut [u8], timeout_dur: Duration) -> Result<Option<&'a mut [u8]>, ReadError> {
        let deadline = Instant::now() + timeout_dur;
        loop {
            if let Some(len) = self.read_length {
                let at = self.bytes_read;
                if buf.len() < len as usize {
                    return Err(ReadError::MessageTooLong { buffer_len: buf.len(), message_len: len });
                }
                if self.read_exact(&mut buf[at .. len as usize], deadline).await?.is_none() {
                    return Ok(None);
                }
                else {
                    self.read_length = None;
                    return Ok(Some(&mut buf[..len as usize]))
                }
            } else {
                let mut header = [0u8; 5];
                self.last_read_tm = Instant::now(); // don't trigger hard timeout on first read
                if self.read_exact(&mut header, deadline).await?.is_none() {
                    return Ok(None);
                }

                let _frame_type = FrameType::try_from(header[0]).map_err(|_| {
                    println!("[tcp] invalid frame type: {}", header[0]);
                    ReadError::InvalidFrameType
                })?;
                let len = u32::from_le_bytes([header[1], header[2], header[3], header[4]]);
                if len == 0 {
                    return Ok(Some(&mut buf[..0]));
                }

                self.read_length = Some(len);
                self.bytes_read = 0;
                self.last_read_tm = Instant::now();

                if buf.len() < len as usize {
                    // Caller must grow the buffer and retry; framing state is preserved.
                    return Err(ReadError::MessageTooLong { buffer_len: buf.len(), message_len: len });
                }
            }
        }
    }

    /// Read exactly `buf.len()` bytes. Returns `Ok(None)` if `deadline` reached or Err(IncompleteRead) of hard timeout was reached (partial read timeout).
    /// self.last_read_tm is expected to be set from outside, or otherwise false hard timeout may be triggered immediately.
    /// Partial reads allow inter-byte gap as big as self.partial_read_tm.
    async fn read_exact<'a>(&mut self, buf: &'a mut [u8], deadline: Instant) -> Result<Option<&'a mut [u8]>, ReadError> {
        let mut read = 0;
        loop {
            // after another data read hard deadline may've updated
            let hard_deadline = self.last_read_tm + self.partial_read_timeout;

            let (deadline, is_hard_deadline) = if hard_deadline < deadline {
                (hard_deadline, true)
            }
            else {
                (deadline, false)
            };

            if timeout_deadline(deadline, self.stream.readable()).await.is_none() {
                return if is_hard_deadline {
                    println!("[tcp] read_exact: partial read timeout");
                    self.last_read_tm = Instant::now(); // if user want's to continue reading otherwise, don't trigger hard timeout immediately next time
                    Err(ReadError::IncompleteRead)
                } else {
                    Ok(None)
                }
            }
            match self.stream.try_read(&mut buf[read..]) {
                Ok(0) => {
                    return Err(ReadError::ConnectionClosed);
                }
                Ok(n) => {
                    self.last_read_tm = Instant::now();
                    read += n;
                    self.bytes_read += n;
                    if read == buf.len() {
                        return Ok(Some(buf));
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::ConnectionReset => {
                    println!("[tcp] connection reset in read_exact");
                    return Err(ReadError::ConnectionClosed);
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => continue, // false wakeup
                Err(e) => {
                    println!("[tcp] read error in read_exact: {e}");
                    return Err(e.into());
                }
            }
        }
    }

    pub fn is_reading_active(&self) -> bool {
        self.read_length.is_some()
    }
}

pub trait TcpChannelMessages {
    type TxMessage: bincode::Encode + bincode::Decode<()>;
    type RxMessage: bincode::Decode<()>;
}

#[derive(Debug, Error)]
pub enum ChannelError {
    #[error("Decode error: {0}")]
    DecodeError(#[from] DecodeError),
    #[error("Encode error: {0}")]
    EncodeError(#[from] EncodeError),
    #[error("Read timeout with partial read")]
    IncompleteRead,
    #[error("Message too long: buffer {buffer_len}, message {message_len}")]
    MessageTooLong { buffer_len: usize, message_len: u32 },
    #[error("Unknown frame type")]
    InvalidFrameType,
    #[error("Write timeout")]
    WriteTimeout,
    #[error("IO error: {0}")]
    IoError(#[from] std::io::Error),
    #[error("Connection closed")]
    ConnectionClosed,
}

impl ChannelError {
    pub fn is_critical(&self) -> bool {
        match self {
            ChannelError::DecodeError(_) => true,
            ChannelError::EncodeError(_) => true,
            ChannelError::IncompleteRead => false,
            ChannelError::MessageTooLong { .. } => true,
            ChannelError::InvalidFrameType => true,
            ChannelError::WriteTimeout => false,
            ChannelError::IoError(_) => true,
            ChannelError::ConnectionClosed => true,
        }
    }
}

impl From<ReadError> for ChannelError {
    fn from(e: ReadError) -> Self {
        match e {
            ReadError::IncompleteRead => ChannelError::IncompleteRead,
            ReadError::ConnectionClosed => ChannelError::ConnectionClosed,
            ReadError::InvalidFrameType => ChannelError::InvalidFrameType,
            ReadError::MessageTooLong { buffer_len, message_len } => ChannelError::MessageTooLong { buffer_len, message_len },
            ReadError::IoError(e) => ChannelError::IoError(e),
        }
    }
}

impl From<WriteError> for ChannelError {
    fn from(e: WriteError) -> Self {
        match e {
            WriteError::Timeout => ChannelError::WriteTimeout,
            WriteError::ConnectionClosed => ChannelError::ConnectionClosed,
            WriteError::EncodeError(e) => ChannelError::EncodeError(e),
            WriteError::IoError(e) => ChannelError::IoError(e),
        }
    }
}

pub struct TcpChannel<P: TcpChannelMessages> {
    stream: TcpFramingWrapper,
    buf: Vec<u8>,
    max_buf_size: usize,
    _p: PhantomData<P>,
}

impl<P: TcpChannelMessages> TcpChannel<P> {
    pub fn new(stream: tokio::net::TcpStream, write_tm: Duration, read_tm: Duration, buf_size: usize) -> Self {
        TcpChannel {
            stream: TcpFramingWrapper::new(stream, write_tm, read_tm),
            buf: vec![0u8; buf_size],
            max_buf_size: buf_size,
            _p: PhantomData,
        }
    }

    pub async fn send(&mut self, msg: P::TxMessage) -> Result<(), WriteError> {
        let encoded = bincode::encode_to_vec(msg, bincode::config::standard())?;
        self.stream.write_lv(&encoded).await
    }

    /// timeout: Duration to return Ok(None) if nothing was received from tcp stream for this duration
    /// For partial read, PARTIAL_READ_TIMEOUT_MS is used and Err(ChannelError::IncompleteRead) is returned
    pub async fn poll_recv(&mut self, timeout: Duration) -> Result<Option<P::RxMessage>, ChannelError> {
        loop {
            match self.stream.poll_read_lv(&mut self.buf, timeout).await {
                Ok(Some(bytes)) => {
                    let (msg, _) = bincode::decode_from_slice(bytes, bincode::config::standard())?;
                    return Ok(Some(msg));
                }
                Ok(None) => return Ok(None),
                Err(ReadError::MessageTooLong { message_len, .. }) if self.stream.is_reading_active() && message_len as usize <= self.max_buf_size => {
                    self.buf.resize(message_len as usize, 0);
                }
                Err(e) => return Err(e.into()),
            }
        }
    }

    pub async fn recv_exact_msg<T, F: FnMut(&P::RxMessage) -> Option<T>>(&mut self, timeout: Duration, mut pred: F) -> Result<Option<T>, ChannelError> {
        let recv_start = Instant::now();

        loop {
            if self.stream.last_read_tm < recv_start && recv_start.elapsed() > timeout {
                // didn't receive any bytes for `timeout`
                return Ok(None);
            }
            match self.poll_recv(Duration::from_millis(100)).await? {
                Some(msg) => return Ok(pred(&msg)),
                None => continue,
            }
        }
    }
}

/// Blocking wrapper: runs a shared single-threaded tokio runtime under the hood.
pub struct TcpChannelBlocking<P: TcpChannelMessages> {
    inner: TcpChannel<P>,
}

impl<P: TcpChannelMessages> TcpChannelBlocking<P> {
    pub fn new(stream: std::net::TcpStream, write_tm: Duration, read_tm: Duration, buf_size: usize) -> std::io::Result<Self> {
        stream.set_nonblocking(true)?;
        let stream = get_runtime().block_on(async { tokio::net::TcpStream::from_std(stream) })?;
        Ok(TcpChannelBlocking { inner: TcpChannel::new(stream, write_tm, read_tm, buf_size) })
    }

    pub fn send(&mut self, msg: P::TxMessage) -> Result<(), WriteError> {
        get_runtime().block_on(self.inner.send(msg))
    }

    pub fn poll_recv(&mut self, timeout: Duration) -> Result<Option<P::RxMessage>, ChannelError> {
        get_runtime().block_on(self.inner.poll_recv(timeout))
    }
}
