use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

use crate::MuxError;

/// Maximum wire frame payload size (16 MiB).
pub const MAX_FRAME_LEN: usize = 16 * 1024 * 1024;

// Client -> Host frame kinds.
const KIND_AUTH: u8 = 0x01;
const KIND_INPUT: u8 = 0x02;
const KIND_CLIENT_RESIZE: u8 = 0x03;
const KIND_QUERY_SCREEN: u8 = 0x04;
const KIND_SIGNAL: u8 = 0x05;
const KIND_KILL: u8 = 0x06;
const KIND_PING: u8 = 0x07;
const KIND_FENCED_INPUT: u8 = 0x08;

// Host -> Client frame kinds.
const KIND_HELLO: u8 = 0x10;
const KIND_OUTPUT: u8 = 0x11;
const KIND_SNAPSHOT: u8 = 0x12;
const KIND_HOST_RESIZE: u8 = 0x13;
const KIND_SCREEN_STATE: u8 = 0x14;
const KIND_EXIT: u8 = 0x15;
const KIND_PONG: u8 = 0x16;
const KIND_VIEWER_INPUT: u8 = 0x17;
const KIND_FENCED_INPUT_RESULT: u8 = 0x18;
const KIND_ERROR: u8 = 0x7f;

/// Connection role advertised by a client on authentication.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ClientRole {
    /// Foreground interactive viewer that may drive PTY size (`TIOCSWINSZ`).
    Driver,
    /// Read/write observer (e.g. secondary pane) that does not hijack PTY size.
    Observer,
    /// Supervising Nexus daemon (control plane + lossless output + resize/kill).
    Daemon,
}

/// Authoritative terminal screen snapshot returned by `QueryScreen`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ScreenState {
    /// Full visible viewport text (all cells, soft-wrapped logical lines joined).
    pub full: String,
    /// Identical visible viewport with `SGR 2` (dim) cells blanked out.
    pub non_dim: String,
    /// Exact physical rows in the visible viewport (`rows` entries).
    pub physical_rows: Vec<String>,
    /// Per-row soft-wrap flags matching `physical_rows`.
    pub row_wrapped: Vec<bool>,
    pub cols: u16,
    pub rows: u16,
    /// 0-indexed cursor row inside the visible viewport.
    pub cursor_row: u16,
    /// 0-indexed cursor column inside the visible viewport.
    pub cursor_col: u16,
    pub cursor_visible: bool,
    pub alt_screen: bool,
    pub child_alive: bool,
    pub child_pid: Option<u32>,
}

/// Frames sent from a client (daemon or attached viewer) to `nexus mux-host`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClientFrame {
    Auth {
        token: String,
        role: ClientRole,
        protocol_version: u32,
    },
    Input(Vec<u8>),
    FencedInput {
        request_id: u64,
        expected_viewer_seq: u64,
        data: Vec<u8>,
    },
    Resize { cols: u16, rows: u16 },
    QueryScreen,
    Signal(i32),
    Kill,
    Ping,
}

/// Frames sent from `nexus mux-host` to a connected client.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostFrame {
    Hello {
        session_id: String,
        protocol_version: u32,
        cols: u16,
        rows: u16,
        child_pid: Option<u32>,
        child_alive: bool,
    },
    Output {
        seq: u64,
        bytes: Vec<u8>,
    },
    Snapshot {
        seq: u64,
        viewer_input_seq: u64,
        viewer_key_seq: u64,
        cols: u16,
        rows: u16,
        bytes: Vec<u8>,
    },
    Resize {
        cols: u16,
        rows: u16,
    },
    ScreenState(ScreenState),
    Exit {
        exit_code: Option<i32>,
    },
    Pong,
    ViewerInput {
        seq: u64,
        key_seq: u64,
        key_bearing: bool,
    },
    FencedInputResult {
        request_id: u64,
        applied: bool,
        viewer_input_seq: u64,
        viewer_key_seq: u64,
    },
    Error(String),
}

fn legacy_protocol_version() -> u32 {
    crate::LEGACY_PROTOCOL_VERSION_V1
}

#[derive(Serialize, Deserialize)]
struct AuthPayload {
    token: String,
    role: ClientRole,
    #[serde(default = "legacy_protocol_version_v1")]
    protocol_version: u32,
}

#[derive(Serialize, Deserialize)]
struct HelloPayload {
    session_id: String,
    protocol_version: u32,
    cols: u16,
    rows: u16,
    child_pid: Option<u32>,
    child_alive: bool,
}

#[derive(Serialize, Deserialize)]
struct ExitPayload {
    exit_code: Option<i32>,
}

async fn write_raw_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    kind: u8,
    payload: &[u8],
) -> Result<(), MuxError> {
    if payload.len() > MAX_FRAME_LEN {
        return Err(MuxError::Protocol(format!(
            "frame payload too large: {} > {MAX_FRAME_LEN}",
            payload.len()
        )));
    }
    let mut header = [0u8; 5];
    header[0] = kind;
    header[1..5].copy_from_slice(&(payload.len() as u32).to_be_bytes());
    writer.write_all(&header).await?;
    if !payload.is_empty() {
        writer.write_all(payload).await?;
    }
    writer.flush().await?;
    Ok(())
}

async fn read_raw_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<(u8, Vec<u8>), MuxError> {
    let mut header = [0u8; 5];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => {
            return Err(MuxError::Closed);
        }
        Err(err) => return Err(MuxError::Io(err)),
    }
    let kind = header[0];
    let len = u32::from_be_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len > MAX_FRAME_LEN {
        return Err(MuxError::Protocol(format!(
            "incoming frame exceeds max length: {len} > {MAX_FRAME_LEN}"
        )));
    }
    let mut payload = vec![0u8; len];
    if len > 0 {
        reader.read_exact(&mut payload).await.map_err(|err| {
            if err.kind() == std::io::ErrorKind::UnexpectedEof {
                MuxError::Closed
            } else {
                MuxError::Io(err)
            }
        })?;
    }
    Ok((kind, payload))
}

pub async fn write_client_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &ClientFrame,
) -> Result<(), MuxError> {
    match frame {
        ClientFrame::Auth {
            token,
            role,
            protocol_version,
        } => {
            let payload = serde_json::to_vec(&AuthPayload {
                token: token.clone(),
                role: *role,
                protocol_version: *protocol_version,
            })
            .map_err(|e| MuxError::Protocol(e.to_string()))?;
            write_raw_frame(writer, KIND_AUTH, &payload).await
        }
        ClientFrame::Input(bytes) => write_raw_frame(writer, KIND_INPUT, bytes).await,
        ClientFrame::FencedInput {
            request_id,
            expected_viewer_seq,
            data,
        } => {
            let mut payload = Vec::with_capacity(16 + data.len());
            payload.extend_from_slice(&request_id.to_be_bytes());
            payload.extend_from_slice(&expected_viewer_seq.to_be_bytes());
            payload.extend_from_slice(data);
            write_raw_frame(writer, KIND_FENCED_INPUT, &payload).await
        }
        ClientFrame::Resize { cols, rows } => {
            let mut buf = [0u8; 4];
            buf[0..2].copy_from_slice(&cols.to_be_bytes());
            buf[2..4].copy_from_slice(&rows.to_be_bytes());
            write_raw_frame(writer, KIND_CLIENT_RESIZE, &buf).await
        }
        ClientFrame::QueryScreen => write_raw_frame(writer, KIND_QUERY_SCREEN, &[]).await,
        ClientFrame::Signal(sig) => {
            write_raw_frame(writer, KIND_SIGNAL, &sig.to_be_bytes()).await
        }
        ClientFrame::Kill => write_raw_frame(writer, KIND_KILL, &[]).await,
        ClientFrame::Ping => write_raw_frame(writer, KIND_PING, &[]).await,
    }
}

pub async fn read_client_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<ClientFrame, MuxError> {
    let (kind, payload) = read_raw_frame(reader).await?;
    match kind {
        KIND_AUTH => {
            let p: AuthPayload = serde_json::from_slice(&payload)
                .map_err(|e| MuxError::Protocol(format!("invalid auth frame: {e}")))?;
            Ok(ClientFrame::Auth {
                token: p.token,
                role: p.role,
                protocol_version: p.protocol_version,
            })
        }
        KIND_INPUT => Ok(ClientFrame::Input(payload)),
        KIND_FENCED_INPUT => {
            if payload.len() < 16 {
                return Err(MuxError::Protocol(format!(
                    "invalid fenced input payload len {}",
                    payload.len()
                )));
            }
            let request_id = u64::from_be_bytes(payload[0..8].try_into().unwrap());
            let expected_viewer_seq = u64::from_be_bytes(payload[8..16].try_into().unwrap());
            Ok(ClientFrame::FencedInput {
                request_id,
                expected_viewer_seq,
                data: payload[16..].to_vec(),
            })
        }
        KIND_CLIENT_RESIZE => {
            if payload.len() != 4 {
                return Err(MuxError::Protocol(format!(
                    "invalid resize payload len {}",
                    payload.len()
                )));
            }
            let cols = u16::from_be_bytes([payload[0], payload[1]]);
            let rows = u16::from_be_bytes([payload[2], payload[3]]);
            Ok(ClientFrame::Resize { cols, rows })
        }
        KIND_QUERY_SCREEN => Ok(ClientFrame::QueryScreen),
        KIND_SIGNAL => {
            if payload.len() != 4 {
                return Err(MuxError::Protocol(format!(
                    "invalid signal payload len {}",
                    payload.len()
                )));
            }
            let sig = i32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
            Ok(ClientFrame::Signal(sig))
        }
        KIND_KILL => Ok(ClientFrame::Kill),
        KIND_PING => Ok(ClientFrame::Ping),
        other => Err(MuxError::Protocol(format!(
            "unknown client frame kind 0x{other:02x}"
        ))),
    }
}

pub async fn write_host_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &HostFrame,
) -> Result<(), MuxError> {
    write_host_frame_for_version(writer, frame, crate::PROTOCOL_VERSION).await
}

pub async fn write_legacy_host_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &HostFrame,
) -> Result<(), MuxError> {
    write_host_frame_for_version(writer, frame, crate::LEGACY_PROTOCOL_VERSION_V1).await
}

pub async fn write_host_frame_for_version<W: AsyncWrite + Unpin>(
    writer: &mut W,
    frame: &HostFrame,
    protocol_version: u32,
) -> Result<(), MuxError> {
    if protocol_version != crate::LEGACY_PROTOCOL_VERSION_V1
        && protocol_version != crate::PROTOCOL_VERSION
    {
        return Err(MuxError::UnsupportedProtocolVersion {
            expected: crate::PROTOCOL_VERSION,
            actual: protocol_version,
        });
    }
    match frame {
        HostFrame::Hello {
            session_id,
            protocol_version,
            cols,
            rows,
            child_pid,
            child_alive,
        } => {
            let payload = serde_json::to_vec(&HelloPayload {
                session_id: session_id.clone(),
                protocol_version: *protocol_version,
                cols: *cols,
                rows: *rows,
                child_pid: *child_pid,
                child_alive: *child_alive,
            })
            .map_err(|e| MuxError::Protocol(e.to_string()))?;
            write_raw_frame(writer, KIND_HELLO, &payload).await
        }
        HostFrame::Output { seq, bytes } => {
            let mut payload = Vec::with_capacity(8 + bytes.len());
            payload.extend_from_slice(&seq.to_be_bytes());
            payload.extend_from_slice(bytes);
            write_raw_frame(writer, KIND_OUTPUT, &payload).await
        }
        HostFrame::Snapshot {
            seq,
            viewer_input_seq,
            viewer_key_seq,
            cols,
            rows,
            bytes,
        } => {
            if protocol_version == crate::LEGACY_PROTOCOL_VERSION_V1 {
                let mut payload = Vec::with_capacity(12 + bytes.len());
                payload.extend_from_slice(&seq.to_be_bytes());
                payload.extend_from_slice(&cols.to_be_bytes());
                payload.extend_from_slice(&rows.to_be_bytes());
                payload.extend_from_slice(bytes);
                write_raw_frame(writer, KIND_SNAPSHOT, &payload).await
            } else {
                let mut payload = Vec::with_capacity(28 + bytes.len());
                payload.extend_from_slice(&seq.to_be_bytes());
                payload.extend_from_slice(&viewer_input_seq.to_be_bytes());
                payload.extend_from_slice(&viewer_key_seq.to_be_bytes());
                payload.extend_from_slice(&cols.to_be_bytes());
                payload.extend_from_slice(&rows.to_be_bytes());
                payload.extend_from_slice(bytes);
                write_raw_frame(writer, KIND_SNAPSHOT, &payload).await
            }
        }
        HostFrame::Resize { cols, rows } => {
            let mut buf = [0u8; 4];
            buf[0..2].copy_from_slice(&cols.to_be_bytes());
            buf[2..4].copy_from_slice(&rows.to_be_bytes());
            write_raw_frame(writer, KIND_HOST_RESIZE, &buf).await
        }
        HostFrame::ScreenState(state) => {
            let payload =
                serde_json::to_vec(state).map_err(|e| MuxError::Protocol(e.to_string()))?;
            write_raw_frame(writer, KIND_SCREEN_STATE, &payload).await
        }
        HostFrame::Exit { exit_code } => {
            let payload = serde_json::to_vec(&ExitPayload {
                exit_code: *exit_code,
            })
            .map_err(|e| MuxError::Protocol(e.to_string()))?;
            write_raw_frame(writer, KIND_EXIT, &payload).await
        }
        HostFrame::Pong => write_raw_frame(writer, KIND_PONG, &[]).await,
        HostFrame::ViewerInput {
            seq,
            key_seq,
            key_bearing,
        } => {
            if protocol_version == crate::LEGACY_PROTOCOL_VERSION_V1 {
                write_raw_frame(writer, KIND_VIEWER_INPUT, &[u8::from(*key_bearing)]).await
            } else {
                let mut buf = [0u8; 17];
                buf[0..8].copy_from_slice(&seq.to_be_bytes());
                buf[8..16].copy_from_slice(&key_seq.to_be_bytes());
                buf[16] = u8::from(*key_bearing);
                write_raw_frame(writer, KIND_VIEWER_INPUT, &buf).await
            }
        }
        HostFrame::FencedInputResult {
            request_id,
            applied,
            viewer_input_seq,
            viewer_key_seq,
        } => {
            if protocol_version == crate::LEGACY_PROTOCOL_VERSION_V1 {
                return Err(MuxError::Protocol(
                    "FencedInputResult is unsupported in mux protocol v1".into(),
                ));
            }
            let mut buf = [0u8; 25];
            buf[0..8].copy_from_slice(&request_id.to_be_bytes());
            buf[8] = u8::from(*applied);
            buf[9..17].copy_from_slice(&viewer_input_seq.to_be_bytes());
            buf[17..25].copy_from_slice(&viewer_key_seq.to_be_bytes());
            write_raw_frame(writer, KIND_FENCED_INPUT_RESULT, &buf).await
        }
        HostFrame::Error(msg) => write_raw_frame(writer, KIND_ERROR, msg.as_bytes()).await,
    }
}

pub async fn read_host_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<HostFrame, MuxError> {
    read_host_frame_for_version(reader, crate::PROTOCOL_VERSION).await
}

pub async fn read_legacy_host_frame<R: AsyncRead + Unpin>(
    reader: &mut R,
) -> Result<HostFrame, MuxError> {
    read_host_frame_for_version(reader, crate::LEGACY_PROTOCOL_VERSION_V1).await
}

pub async fn read_host_frame_for_version<R: AsyncRead + Unpin>(
    reader: &mut R,
    protocol_version: u32,
) -> Result<HostFrame, MuxError> {
    if protocol_version != crate::LEGACY_PROTOCOL_VERSION_V1
        && protocol_version != crate::PROTOCOL_VERSION
    {
        return Err(MuxError::UnsupportedProtocolVersion {
            expected: crate::PROTOCOL_VERSION,
            actual: protocol_version,
        });
    }
    let (kind, payload) = read_raw_frame(reader).await?;
    match kind {
        KIND_HELLO => {
            let p: HelloPayload = serde_json::from_slice(&payload)
                .map_err(|e| MuxError::Protocol(format!("invalid hello frame: {e}")))?;
            Ok(HostFrame::Hello {
                session_id: p.session_id,
                protocol_version: p.protocol_version,
                cols: p.cols,
                rows: p.rows,
                child_pid: p.child_pid,
                child_alive: p.child_alive,
            })
        }
        KIND_OUTPUT => {
            if payload.len() < 8 {
                return Err(MuxError::Protocol(format!(
                    "invalid output payload len {}",
                    payload.len()
                )));
            }
            let seq = u64::from_be_bytes(payload[0..8].try_into().unwrap());
            Ok(HostFrame::Output {
                seq,
                bytes: payload[8..].to_vec(),
            })
        }
        KIND_SNAPSHOT => {
            if protocol_version == crate::LEGACY_PROTOCOL_VERSION_V1 {
                if payload.len() < 12 {
                    return Err(MuxError::Protocol(format!(
                        "invalid v1 snapshot payload len {}",
                        payload.len()
                    )));
                }
                let seq = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                let cols = u16::from_be_bytes([payload[8], payload[9]]);
                let rows = u16::from_be_bytes([payload[10], payload[11]]);
                Ok(HostFrame::Snapshot {
                    seq,
                    viewer_input_seq: 0,
                    viewer_key_seq: 0,
                    cols,
                    rows,
                    bytes: payload[12..].to_vec(),
                })
            } else {
                if payload.len() < 28 {
                    return Err(MuxError::Protocol(format!(
                        "invalid snapshot payload len {}",
                        payload.len()
                    )));
                }
                let seq = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                let viewer_input_seq = u64::from_be_bytes(payload[8..16].try_into().unwrap());
                let viewer_key_seq = u64::from_be_bytes(payload[16..24].try_into().unwrap());
                let cols = u16::from_be_bytes([payload[24], payload[25]]);
                let rows = u16::from_be_bytes([payload[26], payload[27]]);
                Ok(HostFrame::Snapshot {
                    seq,
                    viewer_input_seq,
                    viewer_key_seq,
                    cols,
                    rows,
                    bytes: payload[28..].to_vec(),
                })
            }
        }
        KIND_HOST_RESIZE => {
            if payload.len() != 4 {
                return Err(MuxError::Protocol(format!(
                    "invalid host resize payload len {}",
                    payload.len()
                )));
            }
            let cols = u16::from_be_bytes([payload[0], payload[1]]);
            let rows = u16::from_be_bytes([payload[2], payload[3]]);
            Ok(HostFrame::Resize { cols, rows })
        }
        KIND_SCREEN_STATE => {
            let state: ScreenState = serde_json::from_slice(&payload)
                .map_err(|e| MuxError::Protocol(format!("invalid screen state frame: {e}")))?;
            Ok(HostFrame::ScreenState(state))
        }
        KIND_EXIT => {
            let p: ExitPayload = serde_json::from_slice(&payload)
                .map_err(|e| MuxError::Protocol(format!("invalid exit frame: {e}")))?;
            Ok(HostFrame::Exit {
                exit_code: p.exit_code,
            })
        }
        KIND_PONG => Ok(HostFrame::Pong),
        KIND_VIEWER_INPUT => {
            if protocol_version == crate::LEGACY_PROTOCOL_VERSION_V1 {
                if payload.len() != 1 || payload[0] > 1 {
                    return Err(MuxError::Protocol(format!(
                        "invalid v1 viewer input payload len {}",
                        payload.len()
                    )));
                }
                Ok(HostFrame::ViewerInput {
                    seq: 0,
                    key_seq: 0,
                    key_bearing: payload[0] != 0,
                })
            } else {
                if payload.len() != 17 || payload[16] > 1 {
                    return Err(MuxError::Protocol(format!(
                        "invalid viewer input payload len {}",
                        payload.len()
                    )));
                }
                let seq = u64::from_be_bytes(payload[0..8].try_into().unwrap());
                let key_seq = u64::from_be_bytes(payload[8..16].try_into().unwrap());
                Ok(HostFrame::ViewerInput {
                    seq,
                    key_seq,
                    key_bearing: payload[16] != 0,
                })
            }
        }
        KIND_FENCED_INPUT_RESULT => {
            if protocol_version == crate::LEGACY_PROTOCOL_VERSION_V1 {
                return Err(MuxError::Protocol(
                    "unexpected FencedInputResult on mux protocol v1 stream".into(),
                ));
            }
            if payload.len() != 25 || payload[8] > 1 {
                return Err(MuxError::Protocol(format!(
                    "invalid fenced input result payload len {}",
                    payload.len()
                )));
            }
            let request_id = u64::from_be_bytes(payload[0..8].try_into().unwrap());
            let applied = payload[8] != 0;
            let viewer_input_seq = u64::from_be_bytes(payload[9..17].try_into().unwrap());
            let viewer_key_seq = u64::from_be_bytes(payload[17..25].try_into().unwrap());
            Ok(HostFrame::FencedInputResult {
                request_id,
                applied,
                viewer_input_seq,
                viewer_key_seq,
            })
        }
        KIND_ERROR => {
            let msg = String::from_utf8_lossy(&payload).into_owned();
            Ok(HostFrame::Error(msg))
        }
        other => Err(MuxError::Protocol(format!(
            "unknown host frame kind 0x{other:02x}"
        ))),
    }
}

/// Any byte outside a complete terminal-generated report sequence counts as key input.
pub fn bytes_contain_key_input(mut bytes: &[u8]) -> bool {
    while !bytes.is_empty() {
        let Some(rest) = strip_terminal_report(bytes) else {
            return true;
        };
        bytes = rest;
    }
    false
}

fn strip_terminal_report(bytes: &[u8]) -> Option<&[u8]> {
    if let Some(osc) = bytes.strip_prefix(b"\x1b]") {
        let end = osc.iter().position(|&b| matches!(b, b'\x07' | b'\x1b'))?;
        return osc[end..]
            .strip_prefix(b"\x07")
            .or_else(|| osc[end..].strip_prefix(b"\x1b\\"));
    }

    let csi = bytes.strip_prefix(b"\x1b[")?;
    match csi {
        [b'I' | b'O', rest @ ..] => Some(rest),
        [b'M', _, _, _, rest @ ..] => Some(rest),
        [b'<', rest @ ..] => {
            let rest = strip_decimal_field(rest)?.strip_prefix(b";")?;
            let rest = strip_decimal_field(rest)?.strip_prefix(b";")?;
            match strip_decimal_field(rest)? {
                [b'M' | b'm', rest @ ..] => Some(rest),
                _ => None,
            }
        }
        [b'?' | b'>', rest @ ..] => {
            let end = rest
                .iter()
                .position(|b| *b != b';' && !b.is_ascii_digit())?;
            rest[end..].strip_prefix(b"c")
        }
        _ => {
            let rest = strip_decimal_field(csi)?.strip_prefix(b";")?;
            strip_decimal_field(rest)?.strip_prefix(b"R")
        }
    }
}

fn strip_decimal_field(bytes: &[u8]) -> Option<&[u8]> {
    let digits = bytes.iter().take_while(|b| b.is_ascii_digit()).count();
    (digits != 0).then(|| &bytes[digits..])
}
