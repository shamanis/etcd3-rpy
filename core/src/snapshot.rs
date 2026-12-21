//! The snapshot stream: the database file of one member, delivered in
//! chunks and ending with the 32-byte SHA-256 of everything before them.
//!
//! The stream is consumed by the caller chunk by chunk; the download is
//! cancelled by dropping the object. Nothing keeps the whole snapshot in
//! memory — a database can be as large as its quota.

use tokio::sync::Mutex;

use crate::error::Error;

/// The stream of snapshot chunks. One `next_chunk` call is one chunk: up
/// to 32 KiB of database bytes, with the checksum as the last, shorter
/// chunk. After the end or a failure the stream is exhausted: every
/// further call answers `Ok(None)`.
pub struct SnapshotStream {
    inner: Mutex<Option<etcd_client::SnapshotStreaming>>,
}

impl SnapshotStream {
    pub(crate) fn new(streaming: etcd_client::SnapshotStreaming) -> Self {
        Self {
            inner: Mutex::new(Some(streaming)),
        }
    }

    /// The next chunk of the snapshot: `Ok(Some(bytes))` while chunks
    /// remain, `Ok(None)` once the snapshot has been fully read or the
    /// stream has failed. etcd going away mid-stream is reported as
    /// [`Error::Unavailable`] with the transport text, like a watch does.
    pub async fn next_chunk(&self) -> Result<Option<Vec<u8>>, Error> {
        let mut inner = self.inner.lock().await;
        let Some(streaming) = inner.as_mut() else {
            return Ok(None);
        };
        match streaming.message().await {
            Ok(Some(message)) => Ok(Some(message.blob().to_vec())),
            Ok(None) => {
                *inner = None;
                Ok(None)
            }
            Err(err) => {
                *inner = None;
                let mapped = Error::from(err);
                Err(if mapped.is_disconnect() {
                    Error::Unavailable(disconnect_text(&mapped))
                } else {
                    mapped
                })
            }
        }
    }
}

/// The transport text of a disconnect: the message either way, whatever
/// status code it travelled under.
fn disconnect_text(error: &Error) -> String {
    match error {
        Error::Unavailable(text) => text.clone(),
        Error::ServerFailed { message, .. } => message.clone(),
        _ => "the connection to etcd went away".to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// An exhausted stream answers `Ok(None)` on every further call:
    /// once at the end, and again and again afterwards.
    #[tokio::test]
    async fn an_exhausted_stream_stays_exhausted() {
        let stream = SnapshotStream {
            inner: Mutex::new(None),
        };
        for _ in 0..3 {
            assert_eq!(stream.next_chunk().await.unwrap(), None);
        }
    }

    #[test]
    fn a_disconnect_is_reported_with_its_transport_text() {
        let error = Error::ServerFailed {
            code: crate::error::Code::Unknown,
            message: "h2 protocol error: broken".to_string(),
        };
        assert!(error.is_disconnect());
        assert_eq!(disconnect_text(&error), "h2 protocol error: broken");
        let error = Error::Unavailable("tcp connect error".to_string());
        assert_eq!(disconnect_text(&error), "tcp connect error");
    }
}
