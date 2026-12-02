use std::{fs::File, io::Read, str::FromStr};

use iroh_blobs::ticket::BlobTicket;

use crate::{endpoint_addr::EndpointAddr, error::IrohError};

/// Read-buffer size for hashing; large enough to keep syscalls rare, small enough that hashing a
/// multi-gigabyte file stays flat on memory.
const HASH_CHUNK_BYTES: usize = 64 * 1024;

/// The contents of a blob ticket, decoded without dialing anyone.
#[derive(uniffi::Record, Clone)]
pub struct BlobTicketInfo {
    /// The provider's endpoint id, in the same hex form as `IrohEndpoint::id`.
    pub endpoint_id: String,
    /// The provider's relay and direct addresses carried by the ticket.
    pub addr: EndpointAddr,
    /// The BLAKE3 hash of the content, as 64 lowercase hex characters.
    pub hash: String,
    /// True when the ticket points at a collection (a hash sequence) rather than a single blob.
    pub is_collection: bool,
}

/// Decode a shareable blob ticket into its parts, without dialing. Surrounding whitespace is
/// ignored, since tickets are usually pasted by users.
#[uniffi::export]
pub fn parse_blob_ticket(ticket: String) -> Result<BlobTicketInfo, IrohError> {
    let ticket = BlobTicket::from_str(ticket.trim()).map_err(IrohError::msg)?;
    let addr: EndpointAddr = ticket.addr().clone().into();
    Ok(BlobTicketInfo {
        endpoint_id: addr.id.clone(),
        addr,
        hash: ticket.hash().to_hex().to_string(),
        is_collection: ticket.format().is_hash_seq(),
    })
}

/// BLAKE3 hash of a file's bytes, as iroh-blobs computes it for a raw blob.
#[uniffi::export(async_runtime = "tokio")]
pub async fn blob_hash_of_file(path: String) -> Result<String, IrohError> {
    tokio::task::spawn_blocking(move || -> Result<String, IrohError> {
        let mut file = File::open(&path).map_err(IrohError::msg)?;
        let mut hasher = blake3::Hasher::new();
        let mut buf = vec![0u8; HASH_CHUNK_BYTES];
        loop {
            let n = file.read(&mut buf).map_err(IrohError::msg)?;
            if n == 0 {
                break;
            }
            hasher.update(&buf[..n]);
        }
        Ok(iroh_blobs::Hash::from(hasher.finalize())
            .to_hex()
            .to_string())
    })
    .await
    .map_err(IrohError::msg)?
}
