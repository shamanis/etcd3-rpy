//! Fork detection for clients and runtimes.
//!
//! A tokio runtime, and the gRPC connection living in it, cannot be used
//! from a process created by `fork` after initialization: its threads do
//! not exist in the child and the inherited sockets are shared with the
//! parent. Instead of hanging there, holders remember their PID and refuse.

use crate::error::Error;

/// Remembers the process it was created in and refuses to work elsewhere.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessGuard {
    pid: u32,
}

impl ProcessGuard {
    /// Take the guard for the current process.
    pub fn new() -> Self {
        Self {
            pid: std::process::id(),
        }
    }

    /// The check every holder runs before touching its runtime or client.
    pub fn check(&self) -> Result<(), Error> {
        if self.pid == std::process::id() {
            Ok(())
        } else {
            Err(Error::ForkedProcess)
        }
    }

    /// A guard pretending to belong to another process, for tests only.
    #[cfg(test)]
    pub(crate) fn in_other_process() -> Self {
        Self {
            pid: std::process::id().wrapping_add(1),
        }
    }
}

impl Default for ProcessGuard {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::{Error, ProcessGuard};

    #[test]
    fn own_process_passes() {
        assert!(ProcessGuard::new().check().is_ok());
    }

    #[test]
    fn other_process_is_refused() {
        let err = ProcessGuard::in_other_process().check().unwrap_err();
        assert!(matches!(err, Error::ForkedProcess));
    }
}
