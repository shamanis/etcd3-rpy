//! Thin wrappers over `etcd-client` for the async bridge prototype.
//!
//! Every function forwards to the client crate and returns its `Result`,
//! so the bindings layer sees the crate's own error type.

#![deny(unsafe_code)]

use etcd_client::{Client, GetOptions, WatchOptions, WatchStream};

/// Result alias for the client crate's error type.
pub type Result<T> = std::result::Result<T, etcd_client::Error>;

/// Re-exported so the bindings layer can match on the crate's types
/// without adding its own dependency on the crate.
pub use etcd_client;

/// Open a connection to etcd.
pub async fn connect(endpoints: &[&str]) -> Result<Client> {
    Client::connect(endpoints.to_vec(), None).await
}

/// Store a key-value pair.
pub async fn put(client: &mut Client, key: Vec<u8>, value: Vec<u8>) -> Result<()> {
    client.put(key, value, None).await.map(|_| ())
}

/// Read one key, returning `None` when it does not exist.
pub async fn range(client: &mut Client, key: Vec<u8>) -> Result<Option<Vec<u8>>> {
    let response = client.get(key, Some(GetOptions::new())).await?;
    Ok(response.kvs().first().map(|kv| kv.value().to_vec()))
}

/// Start a watch on one key; poll the returned stream with `message()`.
pub async fn watch(client: &mut Client, key: Vec<u8>) -> Result<WatchStream> {
    client.watch(key, Some(WatchOptions::new())).await
}

/// Start a watch on everything under `prefix`.
pub async fn watch_prefix(client: &mut Client, prefix: Vec<u8>) -> Result<WatchStream> {
    client
        .watch(prefix, Some(WatchOptions::new().with_prefix()))
        .await
}

/// Store `count` numbered keys under `prefix`, in transactions of 128 puts
/// (the etcd default limit on operations per transaction). One RPC per
/// 128 events keeps the client-to-server frame rate low enough for the
/// server's HTTP/2 flow control.
pub async fn put_batch(client: &mut Client, prefix: Vec<u8>, count: usize) -> Result<()> {
    for chunk_start in (0..count).step_by(128) {
        let chunk_end = (chunk_start + 128).min(count);
        let ops: Vec<etcd_client::TxnOp> = (chunk_start..chunk_end)
            .map(|i| {
                let mut key = prefix.clone();
                key.extend_from_slice(format!("/{i}").as_bytes());
                etcd_client::TxnOp::put(key, format!("{i}").into_bytes(), None)
            })
            .collect();
        client.txn(etcd_client::Txn::new().and_then(ops)).await?;
    }
    Ok(())
}

/// True when the error means etcd is unreachable: a transport failure, or
/// an `UNAVAILABLE` gRPC status. Tonic reports a refused TCP connection as
/// a gRPC status, not as an IO error, so both shapes must map to the same
/// "etcd is not reachable" class.
pub fn is_unavailable(err: &etcd_client::Error) -> bool {
    match err {
        etcd_client::Error::IoError(_)
        | etcd_client::Error::TransportError(_)
        | etcd_client::Error::InvalidUri(_) => true,
        etcd_client::Error::GRpcStatus(status) => status.code() == tonic::Code::Unavailable,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::{connect, range};

    #[tokio::test]
    async fn operation_on_closed_port_returns_err() {
        // etcd-client connects lazily, so `connect` itself succeeds against a
        // dead endpoint; the first operation must report the failure as `Err`
        // instead of panicking.
        let mut client = connect(&["http://127.0.0.1:1"])
            .await
            .expect("lazy connect succeeds");
        let result = range(&mut client, b"key".to_vec()).await;
        assert!(result.is_err(), "range must fail on a closed port");
    }
}
