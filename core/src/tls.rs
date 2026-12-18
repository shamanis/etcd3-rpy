//! The TLS settings of `connect`: reading and checking the certificate
//! files, and the rule that the endpoint scheme chooses the transport.
//!
//! `https://` is TLS; `http://` or a bare address is plaintext — the same
//! rule etcdctl and clientv3 follow, never derived from the presence of
//! the TLS arguments. The server certificate is always verified: against
//! the certificates of the CA file when it is given, against the system
//! trust store otherwise — `etcd-client` trusts nothing unless roots are
//! attached explicitly, so a `https://` endpoint without a CA file gets
//! the system store. Verification cannot be disabled.

use std::fs;
use std::path::{Path, PathBuf};

use etcd_client::{Certificate, Identity, TlsOptions};

use crate::error::Error;

/// The PEM block a CA or a client certificate file must contain.
const CERTIFICATE_PEM_BLOCK: &str = "-----BEGIN CERTIFICATE-----";

/// The supported private key PEM blocks: PKCS#8, PKCS#1 and SEC1.
const KEY_PEM_BLOCKS: [&str; 3] = [
    "-----BEGIN PRIVATE KEY-----",
    "-----BEGIN RSA PRIVATE KEY-----",
    "-----BEGIN EC PRIVATE KEY-----",
];

/// The four optional TLS arguments of `connect`.
#[derive(Clone, Debug, Default)]
pub struct TlsArguments {
    ca_cert: Option<PathBuf>,
    cert: Option<PathBuf>,
    key: Option<PathBuf>,
    server_name: Option<String>,
}

impl TlsArguments {
    /// Collect the four optional TLS arguments of `connect`. `cert` and
    /// `key` go together; `server_name` must not be empty.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] before anything is sent.
    pub fn new(
        ca_cert: Option<&Path>,
        cert: Option<&Path>,
        key: Option<&Path>,
        server_name: Option<&str>,
    ) -> Result<Self, Error> {
        match (cert, key) {
            (None, None) => {}
            (Some(_), None) => {
                return Err(Error::InvalidArgument(
                    "`key` is required together with `cert`".to_string(),
                ));
            }
            (None, Some(_)) => {
                return Err(Error::InvalidArgument(
                    "`cert` is required together with `key`".to_string(),
                ));
            }
            (Some(_), Some(_)) => {}
        }
        if server_name == Some("") {
            return Err(Error::InvalidArgument(
                "`server_name` must not be empty".to_string(),
            ));
        }
        Ok(Self {
            ca_cert: ca_cert.map(Path::to_path_buf),
            cert: cert.map(Path::to_path_buf),
            key: key.map(Path::to_path_buf),
            server_name: server_name.map(str::to_string),
        })
    }

    /// Whether any TLS argument was passed.
    fn requested(&self) -> bool {
        self.ca_cert.is_some()
            || self.cert.is_some()
            || self.key.is_some()
            || self.server_name.is_some()
    }

    /// Build the crate's TLS options: the certificates of the CA file when
    /// it was given (replacing the system trust store), the system trust
    /// store otherwise; the client identity and the verification name when
    /// given. The files are read here, once, inside `connect`.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] naming the path when a file is missing,
    /// unreadable, empty or not a PEM file of the expected kind.
    pub(crate) fn build_options(&self) -> Result<TlsOptions, Error> {
        let mut options = TlsOptions::new();
        if let Some(ca_cert) = &self.ca_cert {
            let certificates = read_pem(ca_cert, "CA certificate", &[CERTIFICATE_PEM_BLOCK])?;
            // One call covers a bundle: the crate parses every
            // CERTIFICATE block of the PEM.
            options = options.ca_certificate(Certificate::from_pem(certificates));
        } else {
            options = options.with_native_roots();
        }
        if let (Some(cert), Some(key)) = (&self.cert, &self.key) {
            let certificate = read_pem(cert, "client certificate", &[CERTIFICATE_PEM_BLOCK])?;
            let private_key = read_pem(key, "client key", &KEY_PEM_BLOCKS)?;
            options = options.identity(Identity::from_pem(certificate, private_key));
        }
        if let Some(name) = &self.server_name {
            options = options.domain_name(name.clone());
        }
        Ok(options)
    }
}

/// Read a PEM file and check it contains an expected block.
///
/// # Errors
/// [`Error::InvalidArgument`] naming the path when the file is missing,
/// unreadable, empty or does not contain an expected PEM block.
fn read_pem(path: &Path, what: &str, blocks: &[&str]) -> Result<Vec<u8>, Error> {
    let data = fs::read(path).map_err(|err| {
        Error::InvalidArgument(format!(
            "cannot read the TLS {what} {}: {err}",
            path.display()
        ))
    })?;
    let has_block = std::str::from_utf8(&data)
        .is_ok_and(|text| blocks.iter().any(|block| text.contains(block)));
    if !has_block {
        return Err(Error::InvalidArgument(format!(
            "the TLS {what} {} is not a PEM file of the expected kind",
            path.display()
        )));
    }
    Ok(data)
}

/// Check the endpoints against the TLS arguments: TLS arguments require
/// `https://` endpoints, and `https://` endpoints must not share the list
/// with plaintext ones (`http://` or a bare address) — the scheme of every
/// endpoint decides its transport, and a list has one transport.
///
/// # Errors
/// [`Error::InvalidArgument`] before anything is sent.
pub(crate) fn check_endpoints(endpoints: &[&str], tls: &TlsArguments) -> Result<(), Error> {
    let tls_endpoints = endpoints
        .iter()
        .filter(|e| e.starts_with("https://"))
        .count();
    if tls_endpoints > 0 && tls_endpoints != endpoints.len() {
        return Err(Error::InvalidArgument(
            "https:// endpoints must not be mixed with plaintext endpoints \
             (http:// or a bare address)"
                .to_string(),
        ));
    }
    if tls.requested() && tls_endpoints == 0 {
        return Err(Error::InvalidArgument(
            "the TLS arguments require https:// endpoints".to_string(),
        ));
    }
    Ok(())
}

/// Resolve the TLS arguments against the endpoints: check the scheme rule
/// and, for a TLS list, read the files and build the crate's options.
/// Called before the connection attempt, so every TLS setup mistake is an
/// [`Error::InvalidArgument`] raised synchronously from `connect` — before
/// any runtime is touched and before the first operation could report it.
/// The result is `Some` exactly when the endpoint list is `https://`-only.
///
/// # Errors
/// [`Error::InvalidArgument`] before anything is sent.
pub fn prepare(endpoints: &[&str], tls: Option<TlsArguments>) -> Result<Option<TlsOptions>, Error> {
    let tls = tls.unwrap_or_default();
    check_endpoints(endpoints, &tls)?;
    if endpoints
        .iter()
        .any(|endpoint| endpoint.starts_with("https://"))
    {
        Ok(Some(tls.build_options()?))
    } else {
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::{TlsArguments, check_endpoints, prepare};
    use crate::error::Error;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicU32, Ordering};

    const CERTIFICATE_PEM: &str = "-----BEGIN CERTIFICATE-----\nDATA\n-----END CERTIFICATE-----\n";
    const KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----\nDATA\n-----END PRIVATE KEY-----\n";

    /// A unique scratch directory per call; `tempfile` is not a dependency.
    fn scratch() -> PathBuf {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let dir = std::env::temp_dir().join(format!(
            "etcd3-rpy-tls-test-{}-{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    fn write(name: &str, data: &[u8]) -> PathBuf {
        let dir = scratch();
        let path = dir.join(name);
        fs::write(&path, data).unwrap();
        path
    }

    #[test]
    fn cert_and_key_go_together() {
        let error = match TlsArguments::new(None, Some(Path::new("c.pem")), None, None) {
            Err(Error::InvalidArgument(message)) => message,
            other => panic!("unexpected outcome: {other:?}"),
        };
        assert!(error.contains("`key`"));
        let error = match TlsArguments::new(None, None, Some(Path::new("k.pem")), None) {
            Err(Error::InvalidArgument(message)) => message,
            other => panic!("unexpected outcome: {other:?}"),
        };
        assert!(error.contains("`cert`"));
    }

    #[test]
    fn an_empty_server_name_is_rejected() {
        assert!(TlsArguments::new(None, None, None, Some("etcd.internal")).is_ok());
        assert!(matches!(
            TlsArguments::new(None, None, None, Some("")),
            Err(Error::InvalidArgument(_))
        ));
        assert!(TlsArguments::new(None, None, None, None).is_ok());
    }

    #[test]
    fn a_missing_file_is_named_in_the_error() {
        let missing = scratch().join("nowhere.pem");
        let args = TlsArguments::new(Some(&missing), None, None, None).unwrap();
        match args.build_options() {
            Err(Error::InvalidArgument(message)) => {
                assert!(message.contains("nowhere.pem"), "{message}");
                assert!(message.contains("CA certificate"), "{message}");
            }
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    #[test]
    fn empty_and_wrong_files_are_not_a_pem_of_the_expected_kind() {
        let empty = write("empty.pem", b"");
        let args = TlsArguments::new(Some(&empty), None, None, None).unwrap();
        assert!(matches!(
            args.build_options(),
            Err(Error::InvalidArgument(_))
        ));
        let text = write("text.pem", b"hello world");
        let args = TlsArguments::new(Some(&text), None, None, None).unwrap();
        assert!(matches!(
            args.build_options(),
            Err(Error::InvalidArgument(_))
        ));
        // A key where a certificate belongs.
        let key = write("key.pem", KEY_PEM.as_bytes());
        let args = TlsArguments::new(Some(&key), None, None, None).unwrap();
        assert!(matches!(
            args.build_options(),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn a_client_key_must_be_a_private_key_block() {
        let cert = write("cert.pem", CERTIFICATE_PEM.as_bytes());
        let key = write("key.pem", CERTIFICATE_PEM.as_bytes());
        let args = TlsArguments::new(None, Some(&cert), Some(&key), None).unwrap();
        assert!(matches!(
            args.build_options(),
            Err(Error::InvalidArgument(_))
        ));
        let key = write("key2.pem", KEY_PEM.as_bytes());
        let args = TlsArguments::new(None, Some(&cert), Some(&key), None).unwrap();
        args.build_options().expect("a matching pair builds");
    }

    #[test]
    fn a_certificate_bundle_builds_as_one_call() {
        let bundle = write(
            "bundle.pem",
            format!("{CERTIFICATE_PEM}{CERTIFICATE_PEM}").as_bytes(),
        );
        let args = TlsArguments::new(Some(&bundle), None, None, None).unwrap();
        args.build_options().expect("a bundle builds");
    }

    #[test]
    fn the_options_carry_the_roots_and_the_identity() {
        // Without a CA file the system trust store is attached.
        let debug = format!("{:?}", TlsArguments::default().build_options().unwrap());
        assert!(debug.contains("with_native_roots: true"), "{debug}");
        // With one, the system store is replaced.
        let ca = write("ca.pem", CERTIFICATE_PEM.as_bytes());
        let cert = write("cert.pem", CERTIFICATE_PEM.as_bytes());
        let key = write("key.pem", KEY_PEM.as_bytes());
        let args =
            TlsArguments::new(Some(&ca), Some(&cert), Some(&key), Some("etcd.internal")).unwrap();
        let debug = format!("{:?}", args.build_options().unwrap());
        assert!(debug.contains("with_native_roots: false"), "{debug}");
        assert!(debug.contains("Some(Identity"), "{debug}");
        assert!(debug.contains("etcd.internal"), "{debug}");
    }

    #[test]
    fn endpoint_schemes_follow_the_one_transport_rule() {
        let none = TlsArguments::default();
        let some = TlsArguments::new(None, None, None, Some("etcd.internal")).unwrap();
        // Plaintext lists are fine without TLS arguments.
        check_endpoints(&["etcd:2379", "http://etcd:2379"], &none).unwrap();
        // ...and reject them.
        for endpoints in [
            vec!["etcd:2379"],
            vec!["http://etcd:2379"],
            vec!["etcd:2379", "http://etcd:2379"],
        ] {
            assert!(
                matches!(
                    check_endpoints(&endpoints, &some),
                    Err(Error::InvalidArgument(_))
                ),
                "{endpoints:?}"
            );
        }
        // https-only lists accept the arguments...
        check_endpoints(&["https://etcd:2379"], &some).unwrap();
        check_endpoints(&["https://etcd:2379", "https://etcd-1:2379"], &none).unwrap();
        // ...but never mix with plaintext ones.
        for endpoints in [
            vec!["https://etcd:2379", "http://etcd-1:2379"],
            vec!["https://etcd:2379", "etcd-1:2379"],
        ] {
            assert!(
                matches!(
                    check_endpoints(&endpoints, &none),
                    Err(Error::InvalidArgument(_))
                ),
                "{endpoints:?}"
            );
        }
    }

    #[test]
    fn prepare_resolves_the_transport_per_list() {
        // A plaintext list with TLS arguments is rejected first.
        let some = TlsArguments::new(None, None, None, Some("etcd.internal")).unwrap();
        assert!(matches!(
            prepare(&["etcd:2379"], Some(some)),
            Err(Error::InvalidArgument(_))
        ));
        // A plaintext list without arguments carries no TLS options.
        let none = TlsArguments::default();
        assert!(
            prepare(&["http://etcd:2379"], Some(none.clone()))
                .unwrap()
                .is_none()
        );
        // An https list builds the options — with the system roots when no
        // CA file was named.
        let prepared = prepare(&["https://etcd:2379"], Some(none))
            .unwrap()
            .expect("an https list prepares TLS");
        let debug = format!("{prepared:?}");
        assert!(debug.contains("with_native_roots: true"), "{debug}");
    }
}
