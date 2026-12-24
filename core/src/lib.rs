//! Rust core of etcd3-rpy.
//!
//! This crate holds the model, the client and the error types. It must stay
//! free of any Python dependency: the `bindings` crate is the only place
//! where the two worlds meet.

#![deny(unsafe_code)]

pub mod auth;
pub mod client;
pub mod error;
pub mod kv;
pub mod lease;
pub mod model;
pub mod process;
mod range;
pub mod snapshot;
pub mod stream;
pub mod tls;
pub mod txn;
pub mod watch;

/// The core version, as reported by the Python package.
pub const VERSION: &str = env!("CARGO_PKG_VERSION");

#[cfg(test)]
mod tests {
    use super::VERSION;

    #[test]
    fn version_is_exposed() {
        assert_eq!(VERSION, "0.2.0");
    }
}
