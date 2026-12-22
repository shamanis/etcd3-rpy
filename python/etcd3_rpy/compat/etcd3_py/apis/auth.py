"""The auth API: enabling, users, roles and permissions."""

from typing import Any

from .base import BaseAPI

__all__ = ["AuthAPI"]


def _header_only(model: Any, header: "dict[str, Any]") -> Any:
    return model(header=header)


def _user_get_build(answer: Any, header: "dict[str, Any]") -> Any:
    from .._convert import _user_get_response

    return _user_get_response(answer, header)


def _role_get_build(answer: Any, header: "dict[str, Any]") -> Any:
    from .._convert import _role_get_response

    return _role_get_response(answer, header)


class AuthAPI(BaseAPI):
    """The authentication management of the old gateway.

    Every answer carries the header of a status read made right before
    the call: the bridge's auth answers carry none of their own.
    """

    def auth_enable(self) -> Any:
        """AuthEnable enables the authentication of the cluster."""
        from ..models import etcdserverpbAuthEnableResponse

        def run(nc: Any) -> Any:
            answer = nc.auth.enable()
            if _is_awaitable(answer):
                return _await_then(answer, None)
            return None

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthEnableResponse, header)

        return self._run_with_header(run, build)

    def auth_disable(self) -> Any:
        """AuthDisable disables the authentication of the cluster.

        The identity stays connected; the ``token`` marker clears,
        because etcd no longer checks one.
        """
        from ..models import etcdserverpbAuthDisableResponse

        def run(nc: Any) -> Any:
            answer = nc.auth.disable()
            if _is_awaitable(answer):
                return _await_then(answer, None)
            return None

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthDisableResponse, header)

        result = self._run_with_header(run, build)
        self.token = None
        return result

    def user_add(self, name: str, password: "str | None" = None) -> Any:
        """UserAdd adds a user; without a password, a passwordless one."""
        from ..models import etcdserverpbAuthUserAddResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthUserAddResponse, header)

        return self._run_with_header(lambda nc: nc.auth.user_add(name, password), build)

    def user_get(self, name: str) -> Any:
        """UserGet returns the user with its roles."""
        return self._run_with_header(lambda nc: nc.auth.user_get(name), _user_get_build)

    def user_list(self) -> Any:
        """UserList lists the users of the cluster."""
        from ..models import etcdserverpbAuthUserListResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            data: "dict[str, Any]" = {"header": dict(header)}
            if answer:
                data["users"] = list(answer)
            return etcdserverpbAuthUserListResponse(**data)

        return self._run_with_header(lambda nc: nc.auth.user_list(), build)

    def user_delete(self, name: str) -> Any:
        """UserDelete deletes the user."""
        from ..models import etcdserverpbAuthUserDeleteResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthUserDeleteResponse, header)

        return self._run_with_header(lambda nc: nc.auth.user_delete(name), build)

    def user_change_password(self, name: str, password: str) -> Any:
        """UserChangePassword changes the password of the user."""
        from ..models import etcdserverpbAuthUserChangePasswordResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthUserChangePasswordResponse, header)

        return self._run_with_header(lambda nc: nc.auth.user_change_password(name, password), build)

    def user_grant_role(self, user: str, role: str) -> Any:
        """UserGrantRole grants the role to the user."""
        from ..models import etcdserverpbAuthUserGrantRoleResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthUserGrantRoleResponse, header)

        return self._run_with_header(lambda nc: nc.auth.user_grant_role(user, role), build)

    def user_revoke_role(self, name: str, role: str) -> Any:
        """UserRevokeRole revokes the role from the user."""
        from ..models import etcdserverpbAuthUserRevokeRoleResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthUserRevokeRoleResponse, header)

        return self._run_with_header(lambda nc: nc.auth.user_revoke_role(name, role), build)

    def role_add(self, name: str) -> Any:
        """RoleAdd adds a role."""
        from ..models import etcdserverpbAuthRoleAddResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthRoleAddResponse, header)

        return self._run_with_header(lambda nc: nc.auth.role_add(name), build)

    def role_get(self, role: str) -> Any:
        """RoleGet returns the role with its permissions."""
        return self._run_with_header(lambda nc: nc.auth.role_get(role), _role_get_build)

    def role_list(self) -> Any:
        """RoleList lists the roles of the cluster."""
        from ..models import etcdserverpbAuthRoleListResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            data: "dict[str, Any]" = {"header": dict(header)}
            if answer:
                data["roles"] = list(answer)
            return etcdserverpbAuthRoleListResponse(**data)

        return self._run_with_header(lambda nc: nc.auth.role_list(), build)

    def role_delete(self, role: str) -> Any:
        """RoleDelete deletes the role."""
        from ..models import etcdserverpbAuthRoleDeleteResponse

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthRoleDeleteResponse, header)

        return self._run_with_header(lambda nc: nc.auth.role_delete(role), build)

    def role_grant_permission(
        self,
        name: str,
        key: Any = None,
        permType: Any = None,
        range_end: Any = None,
        prefix: bool = False,
    ) -> Any:
        """RoleGrantPermission grants a permission on a key range."""
        from .._convert import encode_key
        from ..models import authpbPermissionType, etcdserverpbAuthRoleGrantPermissionResponse

        if isinstance(permType, str):
            perm_type: Any = authpbPermissionType(permType).value
        else:
            perm_type = getattr(permType, "value", permType)
        key_bytes = encode_key(key) if key is not None else b""
        range_end_bytes = encode_key(range_end) if range_end is not None else b""

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthRoleGrantPermissionResponse, header)

        return self._run_with_header(
            lambda nc: nc.auth.role_grant_permission(
                name, key_bytes, perm_type, range_end=range_end_bytes, prefix=prefix
            ),
            build,
        )

    def role_revoke_permission(
        self, role: str, key: Any = None, range_end: Any = None, prefix: bool = False, all: bool = False
    ) -> Any:
        """RoleRevokePermission revokes a permission of a key range."""
        from .._convert import encode_key
        from ..models import etcdserverpbAuthRoleRevokePermissionResponse

        if all:
            key = range_end = "\0"
        key_bytes = encode_key(key) if key is not None else b""
        range_end_bytes = encode_key(range_end) if range_end is not None else b""

        def build(answer: Any, header: "dict[str, Any]") -> Any:
            return _header_only(etcdserverpbAuthRoleRevokePermissionResponse, header)

        return self._run_with_header(
            lambda nc: nc.auth.role_revoke_permission(role, key_bytes, range_end=range_end_bytes, prefix=prefix),
            build,
        )


def _is_awaitable(value: Any) -> bool:
    import inspect

    return inspect.isawaitable(value)


async def _await_then(awaitable: Any, then: Any) -> Any:
    """Await one native answer, then optionally run the next call."""
    result = await awaitable
    if then is not None:
        return await then
    return result
