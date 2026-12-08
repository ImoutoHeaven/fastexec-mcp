//! Framed binary protocol between the host Python controller and the Monty worker child.
//!
//! Wire layout:
//! `[u32 BE header_len][UTF-8 JSON header][u32 BE blob_len][raw binary blob (if blob_len > 0)]`

use crate::lease::{BytePool, Owned, Owner, json_len};
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use std::io::{self, Read, Write};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt};
#[cfg(test)]
use tokio::io::{AsyncWrite, AsyncWriteExt};

/// Maximum combined payload bytes (JSON header + binary blob) per frame: 64 MiB + 64 KiB.
pub(crate) const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024 + 64 * 1024;
/// Each header or blob can occupy up to 64 MiB.
pub(crate) const MAX_BLOB_BYTES: usize = 64 * 1024 * 1024;
/// Maximum Monty suspension events per turn before aborting.
pub(crate) const MAX_SUSPENSIONS: usize = 65_536;
/// Default Monty soft memory limit per turn: 256 MiB.
pub(crate) const MEMORY_LIMIT: usize = 256 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum HostToWorker {
    /// UTF-8 source in the blob leaves room for a full snapshot in Init.
    Source,
    Init {
        max_memory: usize,
        max_recursion_depth: usize,
        max_suspensions: usize,
        max_feed_duration_ms: Option<u64>,
        turn_nonce: String,
    },
    SyncResult {
        call_id: u64,
        ok: bool,
        payload_json: String,
        error: Option<String>,
    },
    FuturesResolved {
        results: Vec<AsyncResult>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AsyncResult {
    pub call_id: u64,
    pub ok: bool,
    pub envelope_json: Option<String>,
    pub error_code: Option<String>,
    pub error_msg: Option<String>,
    pub task_id: Option<String>,
    pub log_path: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct AttachArgs {
    pub mode: u8,
    pub payload: String,
    pub declared_mime: String,
    pub expected_kind: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "camelCase")]
pub(crate) enum WorkerToHost {
    Print {
        chunk: String,
    },
    StartCall {
        call_id: u64,
        tool: String,
        args_json: String,
    },
    Attach {
        call_id: u64,
        args: AttachArgs,
    },
    /// The blob contains big-endian u32 call IDs.
    WaitFutures,
    BeginTrailing,
    Complete,
    Error {
        message: String,
        is_memory_error: bool,
    },
}

pub(super) fn pending_call_ids(bytes: &[u8]) -> impl Iterator<Item = u64> {
    bytes
        .as_chunks::<4>()
        .0
        .iter()
        .map(|id| u64::from(u32::from_be_bytes(*id)))
}

fn validate_frame_lengths(header_len: usize, blob_len: usize) -> io::Result<()> {
    if header_len > MAX_BLOB_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Python frame header exceeds 64 MiB",
        ));
    }
    if blob_len > MAX_BLOB_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame blob ({blob_len} bytes) exceeds {MAX_BLOB_BYTES}-byte limit"),
        ));
    }
    let total = header_len
        .checked_add(blob_len)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "frame length overflow"))?;
    if total > MAX_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("frame payload ({total} bytes) exceeds {MAX_FRAME_BYTES}-byte limit"),
        ));
    }
    Ok(())
}

/// Synchronously writes a framed message (used by the child worker process).
pub(crate) fn write_frame_sync<T: Serialize>(
    writer: &mut impl Write,
    header: &T,
    blob: &[u8],
) -> io::Result<()> {
    let header_bytes = serde_json::to_vec(header)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    validate_frame_lengths(header_bytes.len(), blob.len())?;
    let header_len = u32::try_from(header_bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "header exceeds u32"))?;
    let blob_len = u32::try_from(blob.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "blob exceeds u32"))?;
    writer.write_all(&header_len.to_be_bytes())?;
    writer.write_all(&header_bytes)?;
    writer.write_all(&blob_len.to_be_bytes())?;
    if !blob.is_empty() {
        writer.write_all(blob)?;
    }
    writer.flush()
}

/// Synchronously reads a framed message (used by the child worker process).
/// Returns `Ok(None)` on clean EOF before the header length prefix.
pub(crate) fn read_frame_sync<T: DeserializeOwned>(
    reader: &mut impl Read,
) -> io::Result<Option<(T, Vec<u8>)>> {
    let mut len_buf = [0u8; 4];
    let mut read_so_far = 0;
    while read_so_far < 4 {
        match reader.read(&mut len_buf[read_so_far..]) {
            Ok(0) if read_so_far == 0 => return Ok(None),
            Ok(0) => {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "truncated frame header length",
                ));
            }
            Ok(n) => read_so_far += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    let header_len = u32::from_be_bytes(len_buf) as usize;
    validate_frame_lengths(header_len, 0)?;
    let mut header_bytes = vec![0u8; header_len];
    reader.read_exact(&mut header_bytes)?;

    let mut blob_len_buf = [0u8; 4];
    reader.read_exact(&mut blob_len_buf)?;
    let blob_len = u32::from_be_bytes(blob_len_buf) as usize;
    validate_frame_lengths(header_len, blob_len)?;
    let mut blob = vec![0u8; blob_len];
    if blob_len > 0 {
        reader.read_exact(&mut blob)?;
    }

    let header = serde_json::from_slice(&header_bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    Ok(Some((header, blob)))
}

/// Encodes a framed message into a `BytePool`-leased wire buffer before allocating.
pub(crate) fn encode_frame_leased<T: Serialize>(
    header: &T,
    blob: &[u8],
    pool: &Arc<BytePool>,
) -> io::Result<Owned<Vec<u8>>> {
    let header_len = json_len(header)?;
    validate_frame_lengths(header_len, blob.len())?;
    let wire_len = 8usize
        .checked_add(header_len)
        .and_then(|n| n.checked_add(blob.len()))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "frame wire length overflow"))?;
    let lease = pool.try_acquire(wire_len).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!(
                "Server active memory budget ({} bytes) is full while encoding Python worker frame.",
                pool.limit()
            ),
        )
    })?;
    let header_u32 = u32::try_from(header_len)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "header exceeds u32"))?;
    let blob_u32 = u32::try_from(blob.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "blob exceeds u32"))?;

    let mut wire = Vec::new();
    wire.try_reserve_exact(wire_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            "cannot allocate Python worker frame buffer",
        )
    })?;
    wire.extend_from_slice(&header_u32.to_be_bytes());
    serde_json::to_writer(&mut wire, header)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    wire.extend_from_slice(&blob_u32.to_be_bytes());
    if !blob.is_empty() {
        wire.extend_from_slice(blob);
    }
    Ok(Owned::new(wire, Owner::new(lease)))
}

/// Asynchronously writes a `BytePool`-leased framed message (used in protocol tests).
#[cfg(test)]
pub(crate) async fn write_frame_async<T: Serialize>(
    writer: &mut (impl AsyncWrite + Unpin),
    header: &T,
    blob: &[u8],
    pool: &Arc<BytePool>,
) -> io::Result<()> {
    let wire = encode_frame_leased(header, blob, pool)?;
    writer.write_all(&wire.value).await?;
    writer.flush().await
}

/// Asynchronously reads a framed message, charging `pool` BEFORE allocating header or blob buffers.
/// Returns `Ok(None)` on clean EOF before the header length prefix.
pub(crate) async fn read_frame_async<T: DeserializeOwned>(
    reader: &mut (impl AsyncRead + Unpin),
    pool: &Arc<BytePool>,
) -> io::Result<Option<Owned<(T, Vec<u8>)>>> {
    let mut len_buf = [0u8; 4];
    let mut read_so_far = 0;
    while read_so_far < 4 {
        let n = reader.read(&mut len_buf[read_so_far..]).await?;
        if n == 0 {
            if read_so_far == 0 {
                return Ok(None);
            }
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "truncated frame header length",
            ));
        }
        read_so_far += n;
    }
    let header_len = u32::from_be_bytes(len_buf) as usize;
    validate_frame_lengths(header_len, 0)?;

    // Lease for raw header bytes + deserialized JSON representation.
    let header_budget = header_len.saturating_mul(2);
    let mut lease = pool.try_acquire(header_budget).ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            format!(
                "Server active memory budget ({} bytes) is full while reading Python worker frame.",
                pool.limit()
            ),
        )
    })?;
    let mut header_bytes = Vec::new();
    header_bytes.try_reserve_exact(header_len).map_err(|_| {
        io::Error::new(
            io::ErrorKind::OutOfMemory,
            "cannot allocate Python worker header buffer",
        )
    })?;
    header_bytes.resize(header_len, 0);
    reader.read_exact(&mut header_bytes).await?;

    let mut blob_len_buf = [0u8; 4];
    reader.read_exact(&mut blob_len_buf).await?;
    let blob_len = u32::from_be_bytes(blob_len_buf) as usize;
    validate_frame_lengths(header_len, blob_len)?;

    let mut blob = Vec::new();
    if blob_len > 0 {
        if !lease.try_grow(blob_len) {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                format!(
                    "Server active memory budget ({} bytes) is full while reading Python worker blob.",
                    pool.limit()
                ),
            ));
        }
        blob.try_reserve_exact(blob_len).map_err(|_| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "cannot allocate Python worker blob buffer",
            )
        })?;
        blob.resize(blob_len, 0);
        reader.read_exact(&mut blob).await?;
    }

    let header: T = serde_json::from_slice(&header_bytes)
        .map_err(|error| io::Error::new(io::ErrorKind::InvalidData, error))?;
    drop(header_bytes);
    lease.shrink_to(header_len.saturating_add(blob_len));
    Ok(Some(Owned::new((header, blob), Owner::new(lease))))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn header_blob_and_combined_limits_are_independent() {
        assert!(validate_frame_lengths(MAX_BLOB_BYTES, 0).is_ok());
        assert!(validate_frame_lengths(0, MAX_BLOB_BYTES).is_ok());
        assert!(validate_frame_lengths(MAX_BLOB_BYTES + 1, 0).is_err());
        assert!(validate_frame_lengths(0, MAX_BLOB_BYTES + 1).is_err());
        assert!(validate_frame_lengths(65537, MAX_BLOB_BYTES).is_err());
    }
}
