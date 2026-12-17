//! Authentication credentials and the argument rules of connecting.

use crate::error::Error;
use crate::kv::prefix_range_end;
use crate::range::validate_range;

/// The user and password a client authenticates itself with. They live in
/// the client for its whole lifetime: the connection crate uses them to
/// attach the token to every request and to re-authenticate when the token
/// stops being accepted.
#[derive(Clone, Debug)]
pub struct Credentials {
    pub(crate) user: String,
    pub(crate) password: String,
}

impl Credentials {
    /// Validate the `user` and `password` pair of `connect` and build the
    /// credentials: both or neither, and a non-empty user. `None` for both
    /// is no credentials at all — a lazy, anonymous client. An empty
    /// password is allowed — etcd accepts such a user, it just cannot log
    /// in until a password is set.
    ///
    /// # Errors
    /// [`Error::InvalidArgument`] before anything is sent.
    pub fn validate(user: Option<&str>, password: Option<&str>) -> Result<Option<Self>, Error> {
        match (user, password) {
            (None, None) => Ok(None),
            (Some(_), None) => Err(Error::InvalidArgument(
                "`password` is required together with `user`".to_string(),
            )),
            (None, Some(_)) => Err(Error::InvalidArgument(
                "`user` is required together with `password`".to_string(),
            )),
            (Some(""), _) => Err(Error::InvalidArgument(
                "the user name must not be empty".to_string(),
            )),
            (Some(user), Some(password)) => Ok(Some(Self {
                user: user.to_string(),
                password: password.to_string(),
            })),
        }
    }
}

/// The permission type names the API accepts, mapped to the proto enum.
fn permission_type(name: &str) -> Result<etcd_client::PermissionType, Error> {
    match name {
        "READ" => Ok(etcd_client::PermissionType::Read),
        "WRITE" => Ok(etcd_client::PermissionType::Write),
        "READWRITE" => Ok(etcd_client::PermissionType::Readwrite),
        other => Err(Error::InvalidArgument(format!(
            "`perm_type` must be one of READ, WRITE, READWRITE; got {other:?}"
        ))),
    }
}

/// The stored permission of a grant or a revocation: the same range
/// selectors as a read, with the range end computed here so a revocation
/// matches exactly what was granted. An unknown `perm_type` is rejected
/// locally — etcd would accept and silently store it.
///
/// # Errors
/// [`Error::InvalidArgument`] before anything is sent.
pub(crate) fn build_permission(
    key: &[u8],
    perm_type_name_str: &str,
    range_end: Option<&[u8]>,
    prefix: bool,
) -> Result<etcd_client::Permission, Error> {
    let perm_type = permission_type(perm_type_name_str)?;
    if key.is_empty() {
        return Err(Error::InvalidArgument(
            "the permission `key` must not be empty".to_string(),
        ));
    }
    validate_range(key, range_end, prefix)?;
    let range_end = match (prefix, range_end) {
        (true, _) => prefix_range_end(key)?,
        (false, Some(end)) => end.to_vec(),
        (false, None) => Vec::new(),
    };
    Ok(etcd_client::Permission::new(perm_type, key.to_vec()).with_range_end(range_end))
}

/// The options of a permission revocation over the computed range end.
pub(crate) fn revoke_options(
    range_end: Option<&[u8]>,
    prefix: bool,
) -> Option<etcd_client::RoleRevokePermissionOptions> {
    match (prefix, range_end) {
        (true, _) => Some(etcd_client::RoleRevokePermissionOptions::new().with_prefix()),
        (false, Some(end)) => {
            Some(etcd_client::RoleRevokePermissionOptions::new().with_range_end(end.to_vec()))
        }
        (false, None) => None,
    }
}

/// A user or role name: not empty.
///
/// # Errors
/// [`Error::InvalidArgument`] before anything is sent.
pub(crate) fn validate_name(name: &str, what: &str) -> Result<(), Error> {
    if name.is_empty() {
        return Err(Error::InvalidArgument(format!(
            "the {what} name must not be empty"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod permission_tests {
    use super::{build_permission, permission_type, revoke_options, validate_name};
    use crate::error::Error;

    #[test]
    fn permission_type_accepts_the_three_names_only() {
        assert!(permission_type("READ").is_ok());
        assert!(permission_type("WRITE").is_ok());
        assert!(permission_type("READWRITE").is_ok());
        assert!(matches!(
            permission_type("ADMIN"),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            permission_type("read"),
            Err(Error::InvalidArgument(_))
        ));
    }

    #[test]
    fn build_permission_rejects_bad_arguments() {
        // empty key
        assert!(build_permission(b"", "READ", None, false).is_err());
        // empty name check is separate, but an empty perm type is not a name
        assert!(validate_name("", "user").is_err());
        assert!(validate_name("alice", "user").is_ok());
        // prefix with an explicit range end
        assert!(build_permission(b"k", "READ", Some(b"z"), true).is_err());
        // a range that does not exceed the key
        assert!(build_permission(b"k", "READ", Some(b"k"), false).is_err());
        // the zero byte passes
        assert!(build_permission(b"k", "READ", Some(b"\x00"), false).is_ok());
    }

    #[test]
    fn build_permission_shapes_match_the_read_selectors() {
        // single key: empty range end
        let perm = build_permission(b"k", "WRITE", None, false).unwrap();
        assert_eq!(perm.key(), b"k");
        assert_eq!(perm.range_end(), b"");
        // prefix: the computed prefix end
        let perm = build_permission(b"w/", "READWRITE", None, true).unwrap();
        assert_eq!(perm.key(), b"w/");
        assert_eq!(perm.range_end(), b"w0");
        // explicit range end passes through
        let perm = build_permission(b"a", "READ", Some(b"b"), false).unwrap();
        assert_eq!(perm.range_end(), b"b");
        // all keys from the key
        let perm = build_permission(b"f", "READ", Some(b"\x00"), false).unwrap();
        assert_eq!(perm.range_end(), b"\x00");
    }

    #[test]
    fn revoke_options_mirror_the_grant_shape() {
        assert!(revoke_options(None, false).is_none());
        let options = revoke_options(None, true).unwrap();
        assert!(format!("{options:?}").contains("prefix"));
        let options = revoke_options(Some(b"w0"), false).unwrap();
        // Bytes render as their numbers in Debug; the point is that the
        // range end reached the options.
        assert!(format!("{options:?}").contains("119, 48"));
    }
}

#[cfg(test)]
mod tests {
    use super::Credentials;
    use crate::error::Error;

    #[test]
    fn credentials_come_in_pairs_with_a_non_empty_user() {
        assert!(Credentials::validate(None, None).unwrap().is_none());
        assert!(matches!(
            Credentials::validate(Some("u"), None),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            Credentials::validate(None, Some("p")),
            Err(Error::InvalidArgument(_))
        ));
        assert!(matches!(
            Credentials::validate(Some(""), Some("p")),
            Err(Error::InvalidArgument(_))
        ));
        let credentials =
            Credentials::validate(Some("alice"), Some("")).expect("empty password ok");
        let credentials = credentials.expect("some credentials");
        assert_eq!(credentials.user, "alice");
        assert_eq!(credentials.password, "");
    }
}
