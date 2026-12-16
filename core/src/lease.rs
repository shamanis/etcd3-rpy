//! Lease operations: what every RPC validates before anything is sent, and
//! the mapping onto the client crate's request options.
//!
//! Like the KV options, everything validates before the connection is
//! touched — an unusable argument is a caller bug, not a server condition.
//! Several shapes etcd would silently misread (`ttl <= 0` raised to its
//! configured minimum, `id = 0` meaning "no lease") are rejected instead.

use etcd_client;

use crate::error::Error;

/// The lease TTL must be a positive number of seconds: etcd silently raises
/// zero and negative values to its configured minimum, so a caller asking
/// for them would get a lease on a term they did not order.
///
/// # Errors
/// [`Error::InvalidArgument`] for a TTL below 1.
pub(crate) fn validate_ttl(ttl: i64) -> Result<(), Error> {
    if ttl < 1 {
        return Err(Error::InvalidArgument(
            "lease `ttl` must be at least 1 second".to_string(),
        ));
    }
    Ok(())
}

/// A lease id naming an existing lease (revoke, time_to_live, refresh,
/// keep_alive) must be positive: zero is etcd's "no lease", so it can never
/// name one.
///
/// # Errors
/// [`Error::InvalidArgument`] for zero or a negative id.
pub(crate) fn validate_lease_id(id: i64) -> Result<(), Error> {
    if id <= 0 {
        return Err(Error::InvalidArgument(
            "the lease id must be a positive lease id".to_string(),
        ));
    }
    Ok(())
}

/// The id a grant may request: zero means etcd picks one; lease ids in the
/// etcd API are positive, and `put(lease=-1)` is already rejected for the
/// same reason.
///
/// # Errors
/// [`Error::InvalidArgument`] for a negative id.
pub(crate) fn validate_grant_id(lease_id: i64) -> Result<(), Error> {
    if lease_id < 0 {
        return Err(Error::InvalidArgument(
            "lease `lease_id` must not be negative".to_string(),
        ));
    }
    Ok(())
}

/// The keep-alive interval: the renewal timer has no defined behaviour at
/// zero, at infinity or at a non-number.
///
/// # Errors
/// [`Error::InvalidArgument`] for zero, a negative, a `NaN` or an infinite
/// interval.
pub(crate) fn validate_interval(interval: f64) -> Result<(), Error> {
    if !(interval.is_finite() && interval > 0.0) {
        return Err(Error::InvalidArgument(
            "keep_alive `interval` must be a finite positive number of seconds".to_string(),
        ));
    }
    Ok(())
}

/// The options of a grant: only a requested id changes the request; the
/// TTL travels with the call itself.
pub(crate) fn grant_options(lease_id: i64) -> Option<etcd_client::LeaseGrantOptions> {
    (lease_id != 0).then(|| etcd_client::LeaseGrantOptions::new().with_id(lease_id))
}

/// The options of a time-to-live query: only the request for the attached
/// keys changes the request; the id travels with the call itself.
pub(crate) fn time_to_live_options(keys: bool) -> Option<etcd_client::LeaseTimeToLiveOptions> {
    keys.then(|| etcd_client::LeaseTimeToLiveOptions::new().with_keys())
}

#[cfg(test)]
mod tests {
    use super::{
        grant_options, time_to_live_options, validate_grant_id, validate_interval,
        validate_lease_id, validate_ttl,
    };
    use crate::error::Error;

    fn kind(result: Result<(), Error>) -> &'static str {
        match result {
            Ok(()) => "ok",
            Err(Error::InvalidArgument(_)) => "invalid_argument",
            Err(err) => panic!("unexpected error: {err:?}"),
        }
    }

    #[test]
    fn ttl_rejects_nothing_below_one() {
        assert_eq!(kind(validate_ttl(1)), "ok");
        assert_eq!(kind(validate_ttl(60)), "ok");
        assert_eq!(kind(validate_ttl(0)), "invalid_argument");
        assert_eq!(kind(validate_ttl(-5)), "invalid_argument");
    }

    #[test]
    fn lease_ids_must_name_a_lease() {
        assert_eq!(kind(validate_lease_id(1)), "ok");
        assert_eq!(kind(validate_lease_id(123456789012)), "ok");
        assert_eq!(kind(validate_lease_id(0)), "invalid_argument");
        assert_eq!(kind(validate_lease_id(-7)), "invalid_argument");
    }

    #[test]
    fn requested_grant_ids_may_be_zero_or_positive() {
        assert_eq!(kind(validate_grant_id(0)), "ok");
        assert_eq!(kind(validate_grant_id(123456789012)), "ok");
        assert_eq!(kind(validate_grant_id(-1)), "invalid_argument");
    }

    #[test]
    fn intervals_must_be_finite_and_positive() {
        assert_eq!(kind(validate_interval(0.2)), "ok");
        assert_eq!(kind(validate_interval(20.0)), "ok");
        assert_eq!(kind(validate_interval(0.0)), "invalid_argument");
        assert_eq!(kind(validate_interval(-1.5)), "invalid_argument");
        assert_eq!(kind(validate_interval(f64::NAN)), "invalid_argument");
        assert_eq!(kind(validate_interval(f64::INFINITY)), "invalid_argument");
    }

    #[test]
    fn grant_options_reach_the_crate_request() {
        let rendered = format!("{:?}", grant_options(123456789012).expect("an id"));
        assert!(rendered.contains("id: 123456789012"), "{rendered}");
        assert!(grant_options(0).is_none(), "no options without an id");
    }

    #[test]
    fn time_to_live_options_carry_the_keys_flag() {
        let rendered = format!("{:?}", time_to_live_options(true).expect("keys"));
        assert!(rendered.contains("keys: true"), "{rendered}");
        assert!(
            time_to_live_options(false).is_none(),
            "no options without keys"
        );
    }
}
