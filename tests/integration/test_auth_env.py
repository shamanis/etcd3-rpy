"""The auth test environment itself: the fixtures provision the access
store over the JSON gateway, so a request without a token is refused while
a request with a user's token passes — before the library is involved.
Also the JWT mode: the server issues and accepts real JWT tokens."""

import base64

import pytest

pytestmark = pytest.mark.integration


def test_no_token_is_refused_with_user_name_is_empty(auth_gateway) -> None:
    ok, payload = auth_gateway.call("kv/put", key=b"smoke", value=b"v")
    assert not ok
    assert payload["message"] == "etcdserver: user name is empty"


def test_a_user_token_passes(auth_gateway) -> None:
    token = auth_gateway.authenticate("alice", "alicepw")
    # `smoke` under the writer's own prefix; outside it etcd refuses.
    ok, payload = auth_gateway.call("kv/put", token=token, key=b"w/smoke", value=b"v")
    assert ok, payload
    ok, payload = auth_gateway.call("kv/range", token=token, key=b"w/smoke")
    assert ok, payload
    assert base64.b64decode(payload["kvs"][0]["value"]) == b"v"


def test_a_reader_cannot_write(auth_gateway) -> None:
    token = auth_gateway.authenticate("bob", "bobpw")
    ok, payload = auth_gateway.call("kv/put", token=token, key=b"smoke", value=b"v")
    assert not ok
    assert payload["message"] == "etcdserver: permission denied"


def test_the_access_store_lists_the_provisioned_users(auth_gateway) -> None:
    ok, payload = auth_gateway.root("auth/user/list")
    assert ok, payload
    # Names are proto strings, so the gateway sends them as plain text.
    assert set(payload["users"]) >= {"root", "alice", "bob", "carol"}


def test_jwt_tokens_are_issued_and_accepted(jwt_gateway) -> None:
    token = jwt_gateway.authenticate("alice", "alicepw")
    # A JWT: three dot-separated segments, unlike the opaque simple tokens.
    assert token.count(".") == 2
    ok, payload = jwt_gateway.call("kv/put", token=token, key=b"w/smoke", value=b"v")
    assert ok, payload
