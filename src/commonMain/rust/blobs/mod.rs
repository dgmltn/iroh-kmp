//! Opt-in iroh-blobs surface, compiled only with the `blobs` feature.

mod fetch;
mod node;
mod queue;
mod share;
mod ticket;

#[cfg(test)]
mod fetch_tests;
#[cfg(test)]
mod sendme_tests;
#[cfg(test)]
mod tests;

pub use fetch::{BlobFetch, FetchEvent};
pub use node::{BlobNode, ImportProgress};
pub use share::{BlobShare, ShareEvent};
pub use ticket::{blob_hash_of_file, parse_blob_ticket, BlobTicketInfo};

use std::{str::FromStr, time::Duration};

use iroh::{endpoint::Connection, Endpoint, EndpointAddr};

use crate::error::IrohError;

/// One file in a collection.
#[derive(uniffi::Record, Clone)]
pub struct BlobItem {
    /// The path within the collection, `/`-separated.
    pub name: String,
    pub size: u64,
    /// The BLAKE3 hash of the content, as 64 lowercase hex characters.
    pub hash: String,
}

/// The files in a collection and their combined size.
#[derive(uniffi::Record, Clone)]
pub struct BlobListing {
    pub items: Vec<BlobItem>,
    pub total_size: u64,
}

/// Parse a hash from the 64-character hex form handed across the FFI.
///
/// The shape is checked up front because `Hash::from_str` panics on some malformed input of the
/// wrong length instead of returning an error.
pub(crate) fn parse_hash(hex: &str) -> Result<iroh_blobs::Hash, IrohError> {
    if hex.len() != 64 || !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(IrohError::Generic {
            msg: format!("invalid hash: expected 64 hex characters, got {hex:?}"),
        });
    }
    iroh_blobs::Hash::from_str(hex).map_err(IrohError::msg)
}

/// Like [`IrohError::msg`], but appends the error's sources: the iroh-blobs and irpc errors
/// often display only a variant name such as `Error::Io` and keep the useful part in a source.
pub(crate) fn with_cause(e: impl std::error::Error) -> IrohError {
    let mut msg = e.to_string();
    let mut source = e.source();
    while let Some(cause) = source {
        let text = cause.to_string();
        if !msg.contains(&text) {
            msg.push_str(": ");
            msg.push_str(&text);
        }
        source = cause.source();
    }
    IrohError::Generic { msg }
}

/// The error for a request the sender answered with a failure. A provider refuses a request
/// by resetting the stream with the permission code; that case gets a message of its own, as
/// it is what a stopped or replaced share looks like to a receiver.
pub(crate) fn request_failed(
    sender: iroh::EndpointId,
    e: impl std::error::Error + 'static,
) -> IrohError {
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(&e);
    while let Some(error) = cause {
        let read = error
            .downcast_ref::<iroh::endpoint::ReadError>()
            .or_else(|| {
                error
                    .downcast_ref::<std::io::Error>()
                    .and_then(|io| io.get_ref())
                    .and_then(|inner| inner.downcast_ref::<iroh::endpoint::ReadError>())
            });
        if matches!(read, Some(iroh::endpoint::ReadError::Reset(code)) if *code == iroh_blobs::protocol::ERR_PERMISSION)
        {
            return IrohError::msg(format!(
                "the sender {sender} is not sharing this collection"
            ));
        }
        cause = error.source();
    }
    with_cause(e)
}

/// Adds up sizes a peer reported. A hostile sender can claim any size, so an overflow is an
/// error rather than a panic or a wrapped total.
pub(crate) fn sum_sizes(sizes: impl IntoIterator<Item = u64>) -> Result<u64, IrohError> {
    sizes
        .into_iter()
        .try_fold(0u64, u64::checked_add)
        .ok_or_else(|| IrohError::msg("the collection's sizes add up to more than 2^64 bytes"))
}

/// How long to wait for a connection to the sender before giving up. The endpoint's own
/// handshake timeout is much longer and would leave callers waiting on an offline peer.
pub(crate) const DIAL_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a connected sender has to describe a collection (its sizes, and for `list` its
/// names). A peer that accepts the connection and then stays silent would otherwise hold the
/// caller forever.
pub(crate) const RESPONSE_TIMEOUT: Duration = Duration::from_secs(30);
/// How long a download may go without receiving any bytes before it is given up.
pub(crate) const STALL_TIMEOUT: Duration = Duration::from_secs(60);

/// Opens a blobs-protocol connection to `addr`, or fails with a message naming the sender.
pub(crate) async fn dial(endpoint: &Endpoint, addr: EndpointAddr) -> Result<Connection, IrohError> {
    let id = addr.id;
    match tokio::time::timeout(DIAL_TIMEOUT, endpoint.connect(addr, iroh_blobs::ALPN)).await {
        Ok(Ok(connection)) => Ok(connection),
        Ok(Err(e)) => Err(IrohError::msg(format!(
            "could not reach the sender {id}: {e}"
        ))),
        Err(_) => Err(IrohError::msg(format!(
            "could not reach the sender {id}: no answer within {} seconds",
            DIAL_TIMEOUT.as_secs()
        ))),
    }
}
