//! The Auth sub-API: enabling and disabling authentication, users, roles
//! and permissions — async and sync. The token itself never appears here:
//! the connection crate attaches and renews it.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::Bytes;
use crate::kv::ResponseHeader;
use crate::runtime::block_on_detached;

/// One stored permission of a role: exactly what etcd keeps — the type,
/// the key and the range end. `perm_type` is `"READ"`, `"WRITE"` or
/// `"READWRITE"`, or the decimal number for a type a third-party client
/// stored.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Permission {
    inner: etcd3_rpy_core::model::Permission,
}

#[gen_stub_pymethods]
#[pymethods]
impl Permission {
    /// The permission type: `"READ"`, `"WRITE"`, `"READWRITE"`, or a
    /// decimal number for an undefined stored type.
    #[getter]
    fn perm_type(&self) -> &str {
        &self.inner.perm_type
    }

    #[getter]
    fn key(&self) -> Bytes {
        Bytes(self.inner.key.clone())
    }

    /// `""` for a single key, the computed prefix end for a prefix,
    /// the zero byte for "every key from the key".
    #[getter]
    fn range_end(&self) -> Bytes {
        Bytes(self.inner.range_end.clone())
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, Permission>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "Permission(perm_type='{}', key={:?}, range_end={:?})",
            self.inner.perm_type,
            String::from_utf8_lossy(&self.inner.key),
            String::from_utf8_lossy(&self.inner.range_end),
        )
    }
}

/// The response of an Auth management operation that carries nothing but
/// the header.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct AuthResponse {
    inner: etcd3_rpy_core::model::AuthResponse,
}

impl AuthResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::AuthResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AuthResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, AuthResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        "AuthResponse()".to_string()
    }
}

/// The roles of a user, as `user_get` returns them.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct UserGetResponse {
    inner: etcd3_rpy_core::model::UserGetResponse,
}

impl UserGetResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::UserGetResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl UserGetResponse {
    /// The roles the user holds.
    #[getter]
    fn roles(&self) -> Vec<String> {
        self.inner.roles.clone()
    }

    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, UserGetResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!("UserGetResponse(roles={:?})", self.inner.roles)
    }
}

/// The stored permissions of a role, as `role_get` returns them.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct RoleGetResponse {
    inner: etcd3_rpy_core::model::RoleGetResponse,
}

impl RoleGetResponse {
    pub(crate) fn new(inner: etcd3_rpy_core::model::RoleGetResponse) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl RoleGetResponse {
    /// The permissions in their stored form.
    #[getter]
    fn permissions(&self) -> Vec<Permission> {
        self.inner
            .permissions
            .iter()
            .map(|p| Permission { inner: p.clone() })
            .collect()
    }

    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, RoleGetResponse>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "RoleGetResponse(permissions={})",
            self.inner.permissions.len()
        )
    }
}

/// The async Auth sub-API.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct AsyncAuth {
    core: Arc<CoreClient>,
}

impl AsyncAuth {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncAuth {
    /// Enable authentication cluster-wide; `root` with the `root` role must exist. Repeated calls are not errors.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn enable<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.auth_enable().await.map(AuthResponse::new)
        })
    }

    /// Disable authentication cluster-wide. Repeated calls are not errors.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn disable<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move {
            client.auth_disable().await.map(AuthResponse::new)
        })
    }

    /// Create a user with a password — or, without one, a user that can
    /// only log in with a client certificate whose CN is the name. A
    /// duplicate name is `EtcdRequestError`.
    #[pyo3(signature = (name, password=None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn user_add<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        password: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        let password = password.map(str::to_string);
        future_into_py(py, async move {
            client
                .auth_user_add(&name, password.as_deref())
                .await
                .map(AuthResponse::new)
        })
    }

    /// Read a user's roles. A user may read their own entry without the `root` role.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[UserGetResponse]",
        imports = ("typing"),
    ))]
    fn user_get<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        future_into_py(py, async move {
            client.auth_user_get(&name).await.map(UserGetResponse::new)
        })
    }

    /// The names of every user; requires the `root` role.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[str]]",
        imports = ("typing"),
    ))]
    fn user_list<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move { client.auth_user_list().await })
    }

    /// Delete a user. A missing name is `EtcdRequestError`.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn user_delete<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        future_into_py(py, async move {
            client.auth_user_delete(&name).await.map(AuthResponse::new)
        })
    }

    /// Change a user's password; the user's outstanding tokens stop working.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn user_change_password<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        password: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        let password = password.to_string();
        future_into_py(py, async move {
            client
                .auth_user_change_password(&name, &password)
                .await
                .map(AuthResponse::new)
        })
    }

    /// Grant a role to a user; granting an already held role is not an error.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn user_grant_role<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        role: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        let role = role.to_string();
        future_into_py(py, async move {
            client
                .auth_user_grant_role(&name, &role)
                .await
                .map(AuthResponse::new)
        })
    }

    /// Revoke a role from a user; a role the user does not hold is `EtcdRequestError`.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn user_revoke_role<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        role: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        let role = role.to_string();
        future_into_py(py, async move {
            client
                .auth_user_revoke_role(&name, &role)
                .await
                .map(AuthResponse::new)
        })
    }

    /// Create a role with no permissions. A duplicate name is `EtcdRequestError`.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn role_add<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        future_into_py(py, async move {
            client.auth_role_add(&name).await.map(AuthResponse::new)
        })
    }

    /// Read a role's stored permissions. A user may read a role they hold without the `root` role.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[RoleGetResponse]",
        imports = ("typing"),
    ))]
    fn role_get<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        future_into_py(py, async move {
            client.auth_role_get(&name).await.map(RoleGetResponse::new)
        })
    }

    /// The names of every role; requires the `root` role.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[str]]",
        imports = ("typing"),
    ))]
    fn role_list<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        future_into_py(py, async move { client.auth_role_list().await })
    }

    /// Delete a role — it disappears from every user holding it.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn role_delete<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        future_into_py(py, async move {
            client.auth_role_delete(&name).await.map(AuthResponse::new)
        })
    }

    /// Grant a permission of `perm_type` (`READ`, `WRITE`, `READWRITE`) on one key, a range, a prefix or every key from the key.
    #[pyo3(signature = (name, key, perm_type, *, range_end=Bytes(Vec::new()), prefix=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn role_grant_permission<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        key: Bytes,
        perm_type: &str,
        range_end: Bytes,
        prefix: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        let perm_type = perm_type.to_string();
        future_into_py(py, async move {
            client
                .auth_role_grant_permission(
                    &name,
                    &key.0,
                    &perm_type,
                    Some(range_end.0.as_slice()).filter(|e| !e.is_empty()),
                    prefix,
                )
                .await
                .map(AuthResponse::new)
        })
    }

    /// Revoke the permission on exactly this key and range end — the same selectors as the grant.
    #[pyo3(signature = (name, key, *, range_end=Bytes(Vec::new()), prefix=false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AuthResponse]",
        imports = ("typing"),
    ))]
    fn role_revoke_permission<'py>(
        &self,
        py: Python<'py>,
        name: &str,
        key: Bytes,
        range_end: Bytes,
        prefix: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let client = self.core.clone();
        let name = name.to_string();
        future_into_py(py, async move {
            client
                .auth_role_revoke_permission(
                    &name,
                    &key.0,
                    Some(range_end.0.as_slice()).filter(|e| !e.is_empty()),
                    prefix,
                )
                .await
                .map(AuthResponse::new)
        })
    }
}

/// The synchronous Auth sub-API: the same methods as [`AsyncAuth`],
/// without `await`.
#[gen_stub_pyclass]
#[pyclass]
pub(crate) struct Auth {
    core: Arc<CoreClient>,
}

impl Auth {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Auth {
    /// Enable authentication cluster-wide; `root` with the `root` role must exist. Repeated calls are not errors.
    fn enable(&self, py: Python<'_>) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client.auth_enable().await.map(AuthResponse::new)
        })
    }

    /// Disable authentication cluster-wide. Repeated calls are not errors.
    fn disable(&self, py: Python<'_>) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        block_on_detached(py, async move {
            client.auth_disable().await.map(AuthResponse::new)
        })
    }

    /// Create a user with a password — or, without one, a user that can
    /// only log in with a client certificate whose CN is the name. A
    /// duplicate name is `EtcdRequestError`.
    #[pyo3(signature = (name, password=None))]
    fn user_add(
        &self,
        py: Python<'_>,
        name: &str,
        password: Option<&str>,
    ) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        let password = password.map(str::to_string);
        block_on_detached(py, async move {
            client
                .auth_user_add(&name, password.as_deref())
                .await
                .map(AuthResponse::new)
        })
    }

    /// Read a user's roles. A user may read their own entry without the `root` role.
    fn user_get(&self, py: Python<'_>, name: &str) -> PyResult<UserGetResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        block_on_detached(py, async move {
            client.auth_user_get(&name).await.map(UserGetResponse::new)
        })
    }

    /// The names of every user; requires the `root` role.
    fn user_list(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let client = self.core.clone();
        block_on_detached(py, async move { client.auth_user_list().await })
    }

    /// Delete a user. A missing name is `EtcdRequestError`.
    fn user_delete(&self, py: Python<'_>, name: &str) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        block_on_detached(py, async move {
            client.auth_user_delete(&name).await.map(AuthResponse::new)
        })
    }

    /// Change a user's password; the user's outstanding tokens stop working.
    fn user_change_password(
        &self,
        py: Python<'_>,
        name: &str,
        password: &str,
    ) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        let password = password.to_string();
        block_on_detached(py, async move {
            client
                .auth_user_change_password(&name, &password)
                .await
                .map(AuthResponse::new)
        })
    }

    /// Grant a role to a user; granting an already held role is not an error.
    fn user_grant_role(&self, py: Python<'_>, name: &str, role: &str) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        let role = role.to_string();
        block_on_detached(py, async move {
            client
                .auth_user_grant_role(&name, &role)
                .await
                .map(AuthResponse::new)
        })
    }

    /// Revoke a role from a user; a role the user does not hold is `EtcdRequestError`.
    fn user_revoke_role(&self, py: Python<'_>, name: &str, role: &str) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        let role = role.to_string();
        block_on_detached(py, async move {
            client
                .auth_user_revoke_role(&name, &role)
                .await
                .map(AuthResponse::new)
        })
    }

    /// Create a role with no permissions. A duplicate name is `EtcdRequestError`.
    fn role_add(&self, py: Python<'_>, name: &str) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        block_on_detached(py, async move {
            client.auth_role_add(&name).await.map(AuthResponse::new)
        })
    }

    /// Read a role's stored permissions. A user may read a role they hold without the `root` role.
    fn role_get(&self, py: Python<'_>, name: &str) -> PyResult<RoleGetResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        block_on_detached(py, async move {
            client.auth_role_get(&name).await.map(RoleGetResponse::new)
        })
    }

    /// The names of every role; requires the `root` role.
    fn role_list(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        let client = self.core.clone();
        block_on_detached(py, async move { client.auth_role_list().await })
    }

    /// Delete a role — it disappears from every user holding it.
    fn role_delete(&self, py: Python<'_>, name: &str) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        block_on_detached(py, async move {
            client.auth_role_delete(&name).await.map(AuthResponse::new)
        })
    }

    /// Grant a permission of `perm_type` (`READ`, `WRITE`, `READWRITE`) on one key, a range, a prefix or every key from the key.
    #[pyo3(signature = (name, key, perm_type, *, range_end=Bytes(Vec::new()), prefix=false))]
    fn role_grant_permission(
        &self,
        py: Python<'_>,
        name: &str,
        key: Bytes,
        perm_type: &str,
        range_end: Bytes,
        prefix: bool,
    ) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        let perm_type = perm_type.to_string();
        block_on_detached(py, async move {
            client
                .auth_role_grant_permission(
                    &name,
                    &key.0,
                    &perm_type,
                    Some(range_end.0.as_slice()).filter(|e| !e.is_empty()),
                    prefix,
                )
                .await
                .map(AuthResponse::new)
        })
    }

    /// Revoke the permission on exactly this key and range end — the same selectors as the grant.
    #[pyo3(signature = (name, key, *, range_end=Bytes(Vec::new()), prefix=false))]
    fn role_revoke_permission(
        &self,
        py: Python<'_>,
        name: &str,
        key: Bytes,
        range_end: Bytes,
        prefix: bool,
    ) -> PyResult<AuthResponse> {
        let client = self.core.clone();
        let name = name.to_string();
        block_on_detached(py, async move {
            client
                .auth_role_revoke_permission(
                    &name,
                    &key.0,
                    Some(range_end.0.as_slice()).filter(|e| !e.is_empty()),
                    prefix,
                )
                .await
                .map(AuthResponse::new)
        })
    }
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<AsyncAuth>()?;
    module.add_class::<Auth>()?;
    module.add_class::<AuthResponse>()?;
    module.add_class::<UserGetResponse>()?;
    module.add_class::<RoleGetResponse>()?;
    module.add_class::<Permission>()?;
    Ok(())
}
