"""The Auth sub-API surface: both clients carry `auth` with the same
fifteen operations under the same names, the credentials belong to
`connect`, and the token never appears in the public names. Argument
validation runs before anything touches the network.

No test here builds a client: starting a runtime in this process would
break the `configure` ordering that `test_configure.py` relies on. The
`repr` of a connected client is covered by the integration suite."""

import inspect

import pytest

import etcd3_rpy
from etcd3_rpy import EtcdInvalidArgument

AUTH_METHODS = [
    "enable",
    "disable",
    "user_add",
    "user_get",
    "user_list",
    "user_delete",
    "user_change_password",
    "user_grant_role",
    "user_revoke_role",
    "role_add",
    "role_get",
    "role_list",
    "role_delete",
    "role_grant_permission",
    "role_revoke_permission",
]

AUTH_LEADS = {
    "enable": [],
    "disable": [],
    "user_add": ["name", "password"],
    "user_get": ["name"],
    "user_list": [],
    "user_delete": ["name"],
    "user_change_password": ["name", "password"],
    "user_grant_role": ["name", "role"],
    "user_revoke_role": ["name", "role"],
    "role_add": ["name"],
    "role_get": ["name"],
    "role_list": [],
    "role_delete": ["name"],
    "role_grant_permission": ["name", "key", "perm_type"],
    "role_revoke_permission": ["name", "key"],
}


def _public_names(cls: type) -> set[str]:
    return {name for name, _ in inspect.getmembers(cls) if not name.startswith("_")}


def test_auth_subapis_expose_the_same_methods() -> None:
    assert _public_names(etcd3_rpy.Auth) == _public_names(etcd3_rpy.AsyncAuth)
    assert _public_names(etcd3_rpy.Auth) == set(AUTH_METHODS)


def test_auth_operations_have_the_same_arguments() -> None:
    for op in AUTH_METHODS:
        sync_params = list(inspect.signature(getattr(etcd3_rpy.Auth, op)).parameters)
        async_params = list(inspect.signature(getattr(etcd3_rpy.AsyncAuth, op)).parameters)
        assert sync_params == async_params, (op, sync_params, async_params)
        parameters = inspect.signature(getattr(etcd3_rpy.Auth, op)).parameters
        names = list(parameters)
        leads = AUTH_LEADS[op]
        # The bound method reports `self` first.
        assert names[1 : 1 + len(leads)] == leads, (op, names)
        for name in names[1 + len(leads) :]:
            assert parameters[name].kind is inspect.Parameter.KEYWORD_ONLY, (op, name)


def test_permission_selectors_are_keyword_only() -> None:
    for cls in (etcd3_rpy.Auth, etcd3_rpy.AsyncAuth):
        for op in ("role_grant_permission", "role_revoke_permission"):
            parameters = inspect.signature(getattr(cls, op)).parameters
            assert parameters["range_end"].kind is inspect.Parameter.KEYWORD_ONLY
            assert parameters["prefix"].kind is inspect.Parameter.KEYWORD_ONLY
            # Both carry defaults (the signature cannot render a bytes
            # default, so only its presence is observable here); the exact
            # selectors are covered by the integration tests.
            assert parameters["range_end"].default is not inspect.Parameter.empty
            assert parameters["prefix"].default is False


def test_no_token_names_in_the_public_api() -> None:
    classes = (
        etcd3_rpy.AsyncClient,
        etcd3_rpy.Client,
        etcd3_rpy.AsyncAuth,
        etcd3_rpy.Auth,
    )
    for cls in classes:
        for name in _public_names(cls):
            assert "token" not in name.lower(), (cls, name)
            assert "authenticate" not in name.lower(), (cls, name)


def test_user_add_password_defaults_to_none() -> None:
    # `None` creates a certificate-only user; an empty string stays a user
    # with the empty password, as before.
    for cls in (etcd3_rpy.Auth, etcd3_rpy.AsyncAuth):
        parameters = inspect.signature(cls.user_add).parameters
        assert parameters["password"].default is None


def test_one_sided_credentials_are_rejected_without_a_connection() -> None:
    # A dead address: any network attempt would surface as EtcdUnavailable
    # (or hang), an EtcdInvalidArgument proves the check ran first.
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:1"], user="alice")
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:1"], password="pw")
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:1"], user="", password="pw")
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.Client.connect(["http://127.0.0.1:1"], user="alice")
    with pytest.raises(EtcdInvalidArgument):
        etcd3_rpy.Client.connect(["http://127.0.0.1:1"], password="pw")
