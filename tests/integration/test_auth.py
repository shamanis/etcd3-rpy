"""The Auth management sub-API against a real secured etcd: the user,
role and permission cycles with etcd's own refusals, the stored shapes of
permissions, the rights in action, and the lifecycle of enabling and
disabling authentication. A closing test walks the same cycle through the
sync client and expects the same results and exceptions.

All names the tests create carry a uuid suffix, so the shared etcd of
`auth_etcd_url` survives the session: the provisioned `root`, `alice`,
`bob` and `carol` are never touched.
"""

import asyncio
from base64 import b64encode
from uuid import uuid4

import pytest

from etcd3_rpy import (
    AsyncClient,
    Client,
    Compare,
    EtcdAuthFailed,
    EtcdInvalidArgument,
    EtcdRequestError,
    TxnOp,
)
from _etcd_auth import Gateway

pytestmark = pytest.mark.integration


def suffix() -> str:
    return uuid4().hex[:8]


def as_root(url: str):
    """The async root client as an async context manager."""

    class Ctx:
        async def __aenter__(self):
            self.client = await AsyncClient.connect(
                [url], user="root", password="rootpw"
            )
            return self.client

        async def __aexit__(self, *exc):
            self.client.close()
            return False

    return Ctx()


def gateway_permission(key: bytes, perm_type: int, range_end: bytes | None) -> dict:
    perm = {"permType": perm_type, "key": b64encode(key).decode()}
    if range_end is not None:
        perm["range_end"] = b64encode(range_end).decode()
    return perm


# --- The user cycle (6.1)


def test_the_user_cycle(auth_gateway: Gateway, auth_etcd_url: str) -> None:
    user = f"u-{suffix()}"
    role = f"r-{suffix()}"

    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            created = await root.auth.user_add(user, "pw1")
            assert created.header.revision > 0
            with pytest.raises(EtcdRequestError) as duplicate:
                await root.auth.user_add(user, "pw2")
            assert duplicate.value.code == "FAILED_PRECONDITION"

            assert (await root.auth.user_get(user)).roles == []
            assert user in await root.auth.user_list()

            await root.auth.role_add(role)
            await root.auth.user_grant_role(user, role)
            # Granting an already held role is not an error.
            await root.auth.user_grant_role(user, role)
            assert (await root.auth.user_get(user)).roles == [role]

            with pytest.raises(EtcdRequestError) as not_held:
                await root.auth.user_revoke_role(user, f"other-{suffix()}")
            assert not_held.value.code == "FAILED_PRECONDITION"

            await root.auth.user_change_password(user, "pw2")
            await root.auth.user_revoke_role(user, role)
            assert (await root.auth.user_get(user)).roles == []

            deleted = await root.auth.user_delete(user)
            assert deleted.header.revision > 0
            with pytest.raises(EtcdRequestError) as missing:
                await root.auth.user_delete(user)
            assert missing.value.code == "FAILED_PRECONDITION"

    asyncio.run(scenario())


def test_deleting_a_role_removes_it_from_its_users(
    auth_gateway: Gateway, auth_etcd_url: str
) -> None:
    user = f"u-{suffix()}"
    role = f"r-{suffix()}"

    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            await root.auth.user_add(user, "pw")
            await root.auth.role_add(role)
            await root.auth.user_grant_role(user, role)
            await root.auth.role_delete(role)
            assert (await root.auth.user_get(user)).roles == []
            with pytest.raises(EtcdRequestError) as missing:
                await root.auth.role_get(role)
            assert missing.value.code == "FAILED_PRECONDITION"
            await root.auth.user_delete(user)

    asyncio.run(scenario())


def test_root_is_protected_while_auth_is_enabled(
    auth_gateway: Gateway, auth_etcd_url: str
) -> None:
    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            with pytest.raises(EtcdRequestError) as refusal:
                await root.auth.user_delete("root")
            assert refusal.value.code == "INVALID_ARGUMENT"

    asyncio.run(scenario())


# --- The role cycle (6.1)


def test_the_role_cycle(auth_gateway: Gateway, auth_etcd_url: str) -> None:
    role = f"r-{suffix()}"

    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            await root.auth.role_add(role)
            with pytest.raises(EtcdRequestError) as duplicate:
                await root.auth.role_add(role)
            assert duplicate.value.code == "FAILED_PRECONDITION"

            assert (await root.auth.role_get(role)).permissions == []
            assert role in await root.auth.role_list()

            await root.auth.role_delete(role)
            with pytest.raises(EtcdRequestError) as missing_get:
                await root.auth.role_get(role)
            assert missing_get.value.code == "FAILED_PRECONDITION"
            with pytest.raises(EtcdRequestError) as missing_delete:
                await root.auth.role_delete(role)
            assert missing_delete.value.code == "FAILED_PRECONDITION"

    asyncio.run(scenario())


# --- The stored shapes of permissions (6.2)


def test_permission_shapes_round_trip(
    auth_gateway: Gateway, auth_etcd_url: str
) -> None:
    role = f"r-{suffix()}"

    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            await root.auth.role_add(role)
            await root.auth.role_grant_permission(role, b"one", "WRITE")
            await root.auth.role_grant_permission(role, b"pfx/", "READWRITE", prefix=True)
            await root.auth.role_grant_permission(role, b"a", "READ", range_end=b"b")
            await root.auth.role_grant_permission(role, b"f", "READ", range_end=b"\x00")

            stored = {
                (p.key, p.range_end): p.perm_type
                for p in (await root.auth.role_get(role)).permissions
            }
            # etcd stores the computed shapes: a key keeps an empty end, a
            # prefix keeps its computed end, the zero byte stays itself.
            assert stored[(b"one", b"")] == "WRITE"
            assert stored[(b"pfx/", b"pfx0")] == "READWRITE"
            assert stored[(b"a", b"b")] == "READ"
            assert stored[(b"f", b"\x00")] == "READ"

            # Granting again over the same key and range end replaces the
            # type.
            await root.auth.role_grant_permission(role, b"one", "READ")
            stored = {
                (p.key, p.range_end): p.perm_type
                for p in (await root.auth.role_get(role)).permissions
            }
            assert stored[(b"one", b"")] == "READ"
            assert len(stored) == 4

            # The exact revoke removes exactly that entry.
            await root.auth.role_revoke_permission(role, b"pfx/", prefix=True)
            stored = {
                (p.key, p.range_end): p.perm_type
                for p in (await root.auth.role_get(role)).permissions
            }
            assert (b"pfx/", b"pfx0") not in stored
            assert len(stored) == 3

    asyncio.run(scenario())


def test_all_keys_permission_grants_everything(
    auth_gateway: Gateway, auth_etcd_url: str
) -> None:
    user = f"u-{suffix()}"
    role = f"r-{suffix()}"

    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            await root.auth.role_add(role)
            await root.auth.role_grant_permission(
                role, b"\x00", "READWRITE", range_end=b"\x00"
            )
            await root.auth.user_add(user, "pw")
            await root.auth.user_grant_role(user, role)

        async with await AsyncClient.connect(
            [auth_etcd_url], user=user, password="pw"
        ) as holder:
            key = f"w/all/{suffix()}".encode()
            await holder.kv.put(key, b"v")
            assert await holder.kv.get(key) is not None

    asyncio.run(scenario())


def test_a_revocation_must_repeat_the_granted_shape(
    auth_gateway: Gateway, auth_etcd_url: str
) -> None:
    role = f"r-{suffix()}"

    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            await root.auth.role_add(role)
            await root.auth.role_grant_permission(role, b"pfx/", "READ", prefix=True)
            with pytest.raises(EtcdRequestError) as refusal:
                await root.auth.role_revoke_permission(role, b"pfx/")
            assert refusal.value.code == "FAILED_PRECONDITION"
            assert len((await root.auth.role_get(role)).permissions) == 1

    asyncio.run(scenario())


def test_an_unknown_stored_type_reads_as_its_number(
    auth_gateway: Gateway, auth_etcd_url: str
) -> None:
    role = f"r-{suffix()}"

    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            await root.auth.role_add(role)
            # etcd accepts and stores a type the protocol does not define.
            assert auth_gateway.root(
                "auth/role/grant",
                name=role,
                perm=gateway_permission(b"x/", 7, b"x0"),
            )[0]
            permissions = (await root.auth.role_get(role)).permissions
            assert permissions[0].perm_type == "7"
            assert permissions[0].key == b"x/"
            assert permissions[0].range_end == b"x0"

    asyncio.run(scenario())


# --- The rights in action (6.3)


def test_a_read_only_user_cannot_write(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(
            [auth_etcd_url], user="bob", password="bobpw"
        ) as bob:
            with pytest.raises(EtcdAuthFailed) as refusal:
                await bob.kv.put(b"w/denied", b"v")
            assert refusal.value.code == "PERMISSION_DENIED"

    asyncio.run(scenario())


def test_a_txn_branch_outside_the_rights_rejects_everything(
    auth_etcd_url: str,
) -> None:
    key = f"w/txn/{uuid4().hex}".encode()

    async def scenario() -> None:
        async with await AsyncClient.connect(
            [auth_etcd_url], user="alice", password="alicepw"
        ) as alice:
            await alice.kv.put(key, b"old")
            # The failure branch writes outside alice's rights: etcd checks
            # both branches and refuses the whole transaction.
            with pytest.raises(EtcdAuthFailed) as refusal:
                await alice.kv.txn(
                    compare=[Compare.value(key, "EQUAL", b"old")],
                    success=[TxnOp.put(key, b"new")],
                    failure=[TxnOp.put(f"r/{uuid4().hex}".encode(), b"denied")],
                )
            assert refusal.value.code == "PERMISSION_DENIED"
            stored = await alice.kv.get(key)
            assert stored is not None and stored.value == b"old"

    asyncio.run(scenario())


def test_prev_kv_needs_read_rights(auth_etcd_url: str) -> None:
    key = f"w/pk/{uuid4().hex}".encode()

    async def scenario() -> None:
        async with await AsyncClient.connect(
            [auth_etcd_url], user="alice", password="alicepw"
        ) as alice:
            await alice.kv.put(key, b"v")
            # alice holds READWRITE on `w/`: prev_kv works for her.
            await alice.kv.put(key, b"v2", prev_kv=True)

        async with await AsyncClient.connect(
            [auth_etcd_url], user="bob", password="bobpw"
        ) as bob:
            with pytest.raises(EtcdAuthFailed) as refusal:
                await bob.kv.put(key, b"v3", prev_kv=True)
            assert refusal.value.code == "PERMISSION_DENIED"

    asyncio.run(scenario())


def test_a_foreign_lease_cannot_be_kept_alive(auth_etcd_url: str) -> None:
    lease_key = f"w/lease/{uuid4().hex}".encode()

    async def scenario() -> None:
        async with await AsyncClient.connect(
            [auth_etcd_url], user="alice", password="alicepw"
        ) as alice:
            grant = await alice.lease.grant(60)
            await alice.kv.put(lease_key, b"v", lease=grant.id)

        async with await AsyncClient.connect(
            [auth_etcd_url], user="bob", password="bobpw"
        ) as bob:
            with pytest.raises(EtcdAuthFailed) as refusal:
                await bob.lease.keep_alive(grant.id)
            assert refusal.value.code == "PERMISSION_DENIED"

        async with await AsyncClient.connect(
            [auth_etcd_url], user="alice", password="alicepw"
        ) as alice:
            await alice.lease.revoke(grant.id)

    asyncio.run(scenario())


def test_management_without_root_is_denied(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with await AsyncClient.connect(
            [auth_etcd_url], user="alice", password="alicepw"
        ) as alice:
            with pytest.raises(EtcdAuthFailed) as list_denied:
                await alice.auth.user_list()
            assert list_denied.value.code == "PERMISSION_DENIED"
            with pytest.raises(EtcdAuthFailed) as roles_denied:
                await alice.auth.role_list()
            assert roles_denied.value.code == "PERMISSION_DENIED"
            with pytest.raises(EtcdAuthFailed) as other_denied:
                await alice.auth.user_get("bob")
            assert other_denied.value.code == "PERMISSION_DENIED"
            with pytest.raises(EtcdAuthFailed) as foreign_role:
                await alice.auth.role_get("reader")
            assert foreign_role.value.code == "PERMISSION_DENIED"
            # Reading yourself and your own role is allowed without root.
            assert (await alice.auth.user_get("alice")).roles == ["writer"]
            writer = await alice.auth.role_get("writer")
            assert [p.perm_type for p in writer.permissions] == ["READWRITE"]

    asyncio.run(scenario())


def test_argument_checks_run_before_any_connection() -> None:
    async def scenario() -> None:
        # A dead address: an EtcdInvalidArgument proves no network happened.
        async with await AsyncClient.connect(["http://127.0.0.1:1"]) as client:
            with pytest.raises(EtcdInvalidArgument):
                await client.auth.user_add("", "pw")
            with pytest.raises(EtcdInvalidArgument):
                await client.auth.role_get("")
            with pytest.raises(EtcdInvalidArgument):
                await client.auth.role_grant_permission("r", b"", "READ")
            with pytest.raises(EtcdInvalidArgument):
                await client.auth.role_grant_permission("r", b"k", "ADMIN")
            with pytest.raises(EtcdInvalidArgument):
                await client.auth.role_grant_permission("r", b"k", "READ", range_end=b"k")
            with pytest.raises(EtcdInvalidArgument):
                await client.auth.role_grant_permission(
                    "r", b"k", "READ", range_end=b"z", prefix=True
                )
            with pytest.raises(EtcdInvalidArgument):
                await client.auth.role_revoke_permission("r", b"")

    asyncio.run(scenario())


# --- The lifecycle of authentication (6.4)


def test_the_authentication_lifecycle(own_auth_etcd_url) -> None:
    _container, url = own_auth_etcd_url

    async def scenario() -> None:
        async with await AsyncClient.connect([url]) as anonymous:
            # Without a root user, enabling is refused.
            with pytest.raises(EtcdRequestError) as refusal:
                await anonymous.auth.enable()
            assert refusal.value.code == "FAILED_PRECONDITION"

            await anonymous.auth.user_add("root", "rootpw")
            await anonymous.auth.user_grant_role("root", "root")
            await anonymous.auth.role_add("writer")
            await anonymous.auth.role_grant_permission(
                "writer", b"w/", "READWRITE", prefix=True
            )
            await anonymous.auth.user_add("alice", "alicepw")
            await anonymous.auth.user_grant_role("alice", "writer")

            marker = await anonymous.kv.put(b"w/x", b"pre")
            revision_before = marker.header.revision
            enabled = await anonymous.auth.enable()
            # Enabling authentication carries no write: the header keeps
            # the store revision.
            assert enabled.header.revision == revision_before

        # Requests without a token are refused; root works.
        async with await AsyncClient.connect([url]) as anonymous:
            with pytest.raises(EtcdAuthFailed):
                await anonymous.kv.put(b"w/x", b"v")
        async with await AsyncClient.connect(
            [url], user="root", password="rootpw"
        ) as root:
            await root.kv.put(b"w/x", b"v")
            # Repeated enables are not errors.
            await root.auth.enable()
            await root.auth.disable()
            await root.auth.disable()

        # After disabling, anonymous access works again — and a credentialed
        # connect is refused, because the Authenticate RPC itself is off.
        async with await AsyncClient.connect([url]) as anonymous:
            await anonymous.kv.put(b"w/x", b"v2")
            with pytest.raises(EtcdAuthFailed) as refused:
                await AsyncClient.connect([url], user="root", password="rootpw")
            assert refused.value.code == "FAILED_PRECONDITION"
            # Re-enabling needs no credentials; after it, root works.
            await anonymous.auth.enable()
        async with await AsyncClient.connect(
            [url], user="root", password="rootpw"
        ) as root:
            await root.kv.put(b"w/x", b"v3")

    asyncio.run(scenario())


def test_user_and_role_lists_are_plain_strings(auth_etcd_url: str) -> None:
    async def scenario() -> None:
        async with as_root(auth_etcd_url) as root:
            users = await root.auth.user_list()
            roles = await root.auth.role_list()
            assert all(isinstance(name, str) for name in users)
            assert all(isinstance(name, str) for name in roles)
            # `root` the user exists; the implicit `root` role has no
            # object, so the role list only holds the created roles.
            assert "root" in users
            assert {"reader", "writer"} <= set(roles)

    asyncio.run(scenario())


def test_repr_of_a_connected_client_hides_the_password(auth_etcd_url: str) -> None:
    with Client.connect([auth_etcd_url], user="alice", password="alicepw") as client:
        assert repr(client) == "Client(<etcd>)"
        assert "alicepw" not in repr(client)


# --- The sync twin walks the same cycle (6.5)


def test_the_sync_client_produces_the_same_results(auth_etcd_url: str) -> None:
    user = f"u-{suffix()}"
    role = f"r-{suffix()}"

    with Client.connect([auth_etcd_url], user="root", password="rootpw") as root:
        created = root.auth.user_add(user, "pw1")
        assert created.header.revision > 0
        with pytest.raises(EtcdRequestError) as duplicate:
            root.auth.user_add(user, "pw2")
        assert duplicate.value.code == "FAILED_PRECONDITION"

        assert root.auth.user_get(user).roles == []
        assert user in root.auth.user_list()

        root.auth.role_add(role)
        root.auth.role_grant_permission(role, b"pfx/", "READWRITE", prefix=True)
        root.auth.user_grant_role(user, role)
        stored = root.auth.role_get(role).permissions
        assert [(p.key, p.range_end, p.perm_type) for p in stored] == [
            (b"pfx/", b"pfx0", "READWRITE")
        ]

        with pytest.raises(EtcdRequestError) as missing:
            root.auth.role_get(f"absent-{suffix()}")
        assert missing.value.code == "FAILED_PRECONDITION"

        root.auth.role_delete(role)
        root.auth.user_delete(user)
