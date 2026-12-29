# etcd3-rpy

[![PyPI](https://img.shields.io/pypi/v/etcd3-rpy)](https://pypi.org/project/etcd3-rpy/) [![Python](https://img.shields.io/pypi/pyversions/etcd3-rpy)](https://pypi.org/project/etcd3-rpy/) [![etcd](https://img.shields.io/badge/etcd-3.5%20%7C%203.6%20%7C%203.7-blueviolet)](#etcd-version-differences) [![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](https://github.com/shamanis/etcd3-rpy/blob/main/LICENSE)

Async-first Python client for [etcd](https://etcd.io) with a Rust core.

- Native gRPC transport on top of [`etcd-client`](https://crates.io/crates/etcd-client)
- Async-first API with a matching synchronous client
- Type stubs included, Python 3.12+
- Compatibility shims for painless migration from the old clients,
  [python-etcd3](#migrating-from-python-etcd3) and
  [etcd3-py](#migrating-from-etcd3-py), one import line away

> Release history and the notes for the upcoming release live in
> [CHANGELOG.md](CHANGELOG.md).

## Contents

- [Usage](#usage)
  - [What is in the package](#what-is-in-the-package)
  - [Reading and writing keys](#reading-and-writing-keys)
  - [Transacting](#transacting)
  - [Watching changes](#watching-changes)
  - [Leasing keys](#leasing-keys)
  - [Authenticating](#authenticating)
  - [Connecting over TLS](#connecting-over-tls)
  - [Cluster and maintenance](#cluster-and-maintenance)
  - [Migrating from python-etcd3](#migrating-from-python-etcd3)
  - [Migrating from etcd3-py](#migrating-from-etcd3-py)
  - [Errors](#errors)
  - [Three things to know](#three-things-to-know)
- [Status](#status)
  - [etcd version differences](#etcd-version-differences)
  - [Performance](#performance)
- [Development](#development)
  - [Supported versions](#supported-versions)
  - [Quality gates](#quality-gates)

## Usage

```python
import asyncio

import etcd3_rpy


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        await client.kv.put(b"greeting", b"hello")
        pair = await client.kv.get(b"greeting")
        assert pair is not None
        print(pair.value)

        stream = await client.watch.watch(b"greeting")
        async with stream:
            await client.kv.put(b"greeting", b"again")
            event = await stream.__anext__()
            print(event.type, event.kv.value)


asyncio.run(main())
```

The synchronous client has the same methods without `await`, opens its own
connection on its own runtime, and closes on context exit:

```python
import etcd3_rpy

with etcd3_rpy.Client.connect(["http://127.0.0.1:2379"]) as client:
    client.kv.put(b"greeting", b"hello")
    pair = client.kv.get(b"greeting")
    assert pair is not None
    print(pair.value)
```

### What is in the package

- `AsyncClient` / `Client` — the two clients; `client.kv` holds `put`,
  `get`, `get_range`, `delete`, `compact` and `txn`; `client.watch.watch(key,
  ...)` streams events for a key, a range or a prefix; `client.lease` holds
  `grant`, `revoke`, `time_to_live`, `leases`, `refresh` and `keep_alive` —
  async and sync
- `KeyValue`, `PutResponse`, `GetResponse`, `DeleteResponse`,
  `CompactionResponse`, `ResponseHeader`, `Event` — the data model
- `Compare`, `TxnOp`, `TxnResponse` — the transaction vocabulary
- `LeaseGrantResponse`, `LeaseTimeToLiveResponse`, `LeaseKeepAliveResponse`,
  `LeaseRevokeResponse`, `AsyncKeepAliveStream` / `KeepAliveStream` — the
  lease vocabulary and the renewal streams
- `client.cluster` — `member_list`, `member_add`, `member_remove`,
  `member_update`, `member_promote`; `client.maintenance` — `status`,
  `defragment`, `snapshot`, `hash_kv`, `alarms`, `disarm_alarm`,
  `move_leader`; the addressed member is spelled with `endpoint` — async
  and sync
- `Member`, `Status`, `HashKVResponse`, `Alarm`,
  `AsyncSnapshotStream` / `SnapshotStream` — the cluster and maintenance
  vocabulary and the snapshot streams
- `prefix_range_end(prefix)` — the end of the range covering a prefix
- `configure(worker_threads=None, max_blocking_threads=None)` — async
  runtime tuning, only before the first operation
- `etcd3_rpy.compat.python_etcd3` — the python-etcd3 compatibility layer,
  see [Migrating from python-etcd3](#migrating-from-python-etcd3)
- `etcd3_rpy.compat.etcd3_py` — the etcd3-py compatibility layer, see
  [Migrating from etcd3-py](#migrating-from-etcd3-py)

Keys and values are raw `bytes`, exactly as etcd stores them.

### Reading and writing keys

A read covers one key, a half-open range `[key, range_end)`, or every
key with a prefix — the same selectors as a watch. The zero byte
`b"\x00"` as `range_end` means "all keys from the key", and `b"\x00"`
as both ends means every key in the store.

```python
import asyncio

import etcd3_rpy


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        for i in range(5):
            await client.kv.put(b"config/app/%d" % i, str(i).encode())

        page = await client.kv.get_range(b"config/app/", prefix=True)
        print(page.count)  # the whole range, not the page
        for pair in page.kvs:
            print(pair.key, pair.value)

        one = await client.kv.get(b"config/app/1", revision=page.header.revision)
        assert one is not None


asyncio.run(main())
```

`get_range` options are keyword-only: `range_end`, `prefix`, `limit`
(at most this many pairs), `revision` (the state as of this revision),
`sort_order` (`"NONE"`, `"ASCEND"`, `"DESCEND"`) with `sort_target`
(`"KEY"`, `"VERSION"`, `"CREATE"`, `"MOD"`, `"VALUE"`), `serializable`
(a possibly stale local read), `keys_only`, `count_only`, and the
`min_mod_revision` / `max_mod_revision` / `min_create_revision` /
`max_create_revision` filters. The response carries `kvs`, `count` (the
number of keys in the whole range — `limit` and the revision filters do
not shrink it) and `more` (keys remain beyond the limit).

**Paging.** etcd caps one response at 4 MB; for large ranges read in
pages with `limit` and continue from the last returned key plus
`b"\x00"`. Pin every page to the same `revision` to keep the snapshot
consistent while you walk it:

```python
import asyncio

import etcd3_rpy
from etcd3_rpy import prefix_range_end


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        prefix = b"paged/"
        end = prefix_range_end(prefix)  # b"paged0": one past the prefix
        for i in range(7):
            await client.kv.put(prefix + str(i).encode(), b"x")

        key = prefix
        revision = None
        while True:
            page = await client.kv.get_range(
                key, range_end=end, limit=3, revision=revision, keys_only=True
            )
            for pair in page.kvs:
                print(pair.key)
            if not page.more or not page.kvs:
                break
            key = page.kvs[-1].key + b"\x00"
            if revision is None:
                revision = page.header.revision


asyncio.run(main())
```

`put` options are keyword-only too: `lease` (attach the key to a lease;
0 keeps it lease-free), `prev_kv` (the response carries the pair as it
was), `ignore_value` and `ignore_lease` (rewrite the key keeping its
stored value or lease; `ignore_value` requires an empty `value` and
`ignore_lease` requires `lease` to be 0). `delete` takes the same
selectors as a read plus `prev_kv` to return the removed pairs — note
that `delete(b"\x00", range_end=b"\x00")` removes **every** key in the
store.

`compact(revision)` drops the history before the revision (inclusive):
reads at earlier revisions stop with `EtcdRequestError` and code
`OUT_OF_RANGE`, and so do reads at revisions that do not exist yet.
`physical=True` waits until etcd has removed the entries from its
storage.

```python
import asyncio

import etcd3_rpy
from etcd3_rpy import EtcdRequestError


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        # The previous pair comes back when asked for.
        response = await client.kv.put(b"svc/name", b"api", prev_kv=True)
        print(response.prev_kv)  # None: the key is new
        response = await client.kv.put(b"svc/name", b"api2", prev_kv=True)
        assert response.prev_kv is not None

        # Rewrite keeping the stored value.
        await client.kv.put(b"svc/name", b"", ignore_value=True)

        # Delete one key or a whole prefix.
        deleted = await client.kv.delete(b"svc/", prefix=True)
        print(deleted.deleted)

        # Compact the history: reads before the boundary stop working.
        store = await client.kv.get_range(b"\x00", range_end=b"\x00", count_only=True)
        await client.kv.compact(store.header.revision)
        try:
            await client.kv.get(b"svc/name", revision=store.header.revision - 1)
        except EtcdRequestError as err:
            print(err.code)  # OUT_OF_RANGE


asyncio.run(main())
```

Bad arguments — an empty key, contradictory range selectors, negative
numbers, unknown `sort_order`/`sort_target` names — raise
`EtcdInvalidArgument` before anything is sent to etcd.

### Transacting

`kv.txn` applies a list of operations atomically, choosing the branch by
its comparisons: every comparison of `compare` must hold for `success`
to run, otherwise `failure` runs. Both are lists of `TxnOp` objects,
`compare` is a list of `Compare` objects, and all three are
keyword-only and empty by default.

```python
import asyncio

import etcd3_rpy
from etcd3_rpy import Compare, TxnOp


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        await client.kv.put(b"svc/state", b"primary")

        # Replace the value only while it is still what we read.
        replaced = await client.kv.txn(
            compare=[Compare.value(b"svc/state", "EQUAL", b"primary")],
            success=[TxnOp.put(b"svc/state", b"standby")],
        )
        assert replaced.succeeded

        # The compare no longer holds: the failure branch runs and reads
        # what is actually stored.
        stored = await client.kv.txn(
            compare=[Compare.value(b"svc/state", "EQUAL", b"primary")],
            success=[TxnOp.put(b"svc/state", b"primary")],
            failure=[TxnOp.get(b"svc/state")],
        )
        assert not stored.succeeded
        print(stored.responses[0].kvs[0].value)  # b"standby"


asyncio.run(main())
```

A `succeeded` of `False` does not mean the call failed — it means the
`failure` branch ran. The response carries the whole-transaction
revision in `header.revision` and the answers of the executed branch in
`responses`, in the branch's order: the same `PutResponse`,
`GetResponse` and `DeleteResponse` the top-level operations return
(narrow with `isinstance`), or a nested `TxnResponse` on the place of a
nested transaction — its own `header` is zeroed, etcd sends headers only
for the top level.

A compare is `Compare.value`/`version`/`create_revision`/`mod_revision`/
`lease` with an `op` of `"EQUAL"`, `"NOT_EQUAL"`, `"GREATER"`,
`"LESS"`. An optional `range_end` applies it to every key of
`[key, range_end)` — the comparison holds only when it holds for each of
them, and `b"\x00"` means all keys from the key. A `value` compare on a
missing key is false whatever the operation asks for; the numeric
targets compare against zero, so `Compare.version(key, "EQUAL", 0)`
means "the key does not exist":

```python
import asyncio

import etcd3_rpy
from etcd3_rpy import Compare, TxnOp


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        # Create the key only if it does not exist yet.
        created = await client.kv.txn(
            compare=[Compare.version(b"lock/owner", "EQUAL", 0)],
            success=[TxnOp.put(b"lock/owner", b"me")],
        )
        print(created.succeeded)  # True on the first call, False after


asyncio.run(main())
```

Reads inside a branch see the writes made earlier in the same branch; a
read with an explicit `revision` does not — it reads the store as of
that revision, before the transaction. Nesting is `TxnOp.txn(...)`, at
most 32 levels deep (deeper raises `EtcdInvalidArgument` where the
operation is built: etcd would apply more, but the answer could not be
decoded back). When one operation of the executed branch cannot run — a
`put` with `ignore_value` on a missing key, an unknown lease — etcd
rejects the whole transaction and nothing is applied; the call raises
`EtcdRequestError` with the gRPC `code`. The same code reports etcd's
own limits: more than 128 operations (the server default) or a request
over 1.5 MB.

The synchronous client has the same `kv.txn` with the same arguments.

### Watching changes

`watch` follows a key, a range or a prefix. The call returns only after
etcd has confirmed the watcher, so a change made right after it is not
missed; failures of the creation — etcd unreachable, the requested
history already compacted — are raised by the call or by the first read
of the stream.

```python
import asyncio

import etcd3_rpy


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        stream = await client.watch.watch(b"config/", prefix=True, prev_kv=True)
        async with stream:
            await client.kv.put(b"config/answer", b"42")
            event = await stream.__anext__()
            print(event.type, event.kv.key, event.kv.value)


asyncio.run(main())
```

Options are keyword-only: `range_end` (the half-open range
`[key, range_end)`, the zero byte `b"\x00"` for all keys from the key),
`prefix`, `start_revision` (inclusive), `prev_kv`, `no_put` and
`no_delete`.

**Resuming after a break.** The library never reconnects on its own: a
break ends the stream with `EtcdWatchInterrupted` carrying
`resume_revision`, and a fresh watch from that revision delivers
everything after the last delivered change — without gaps or duplicates.

```python
import asyncio

import etcd3_rpy
from etcd3_rpy import EtcdCompacted, EtcdWatchInterrupted


async def follow(client, key, handler):
    revision = 0
    while True:
        try:
            stream = await client.watch.watch(key, start_revision=revision or None)
            async with stream:
                async for event in stream:
                    await handler(event)
                    if event.kv is not None:
                        revision = event.kv.mod_revision + 1
        except EtcdWatchInterrupted as exc:
            # The connection broke: continue right after what was received.
            revision = exc.resume_revision
        except EtcdCompacted as exc:
            # The history is gone: re-read the current state and continue
            # from the revision that re-read reports.
            revision = await resync(client, key, exc.compact_revision)


# follow(client, key, handler) keeps running until cancelled; resync() is
# your own re-read of the state, returning the revision to continue from.
```

`EtcdCompacted` is a subclass of `EtcdWatchCancelled`: an
`except EtcdWatchCancelled` handler catches both, and the compaction
case stays distinguishable by class and by `compact_revision`.

The synchronous client streams with the same options: iteration blocks
with the GIL released, `close()` (or the `with` block) stops it, and the
errors are the same.

```python
import threading

import etcd3_rpy

with etcd3_rpy.Client.connect(["http://127.0.0.1:2379"]) as client:
    with client.watch.watch(b"config/", prefix=True) as stream:
        # Produce a change from anywhere - here, a helper thread:
        threading.Thread(
            target=lambda: client.kv.put(b"config/answer", b"42"), daemon=True
        ).start()
        for event in stream:
            print(event.type, event.kv.key, event.kv.value)
            break  # a real handler keeps iterating
```

`stream.revision` and `stream.resume_revision` report how far the stream
has received changes; `revision` can run ahead of what your code has
processed, so for checkpoints use the `mod_revision` of the handled
event.

### Leasing keys

A lease makes keys disappear on their own: attach keys to it with
`put(lease=...)`, and they are deleted when the lease expires or is
revoked. Grant one, renew it, and let it go:

```python
import asyncio

import etcd3_rpy


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        grant = await client.lease.grant(60)
        await client.kv.put(b"service/leader", b"me", lease=grant.id)

        # keep_alive renews the lease in the background, every third of
        # the TTL here, without this process doing anything; the call
        # returns only after etcd confirmed a renewal.
        stream = await client.lease.keep_alive(grant.id)
        renewal = await stream.__anext__()
        print("renewed to", renewal.ttl)

        # Closing the stream (or dropping the last reference) stops the
        # renewal; revoke deletes the attached keys right away.
        await stream.aclose()
        await client.lease.revoke(grant.id)
        assert await client.kv.get(b"service/leader") is None


asyncio.run(main())
```

`grant(ttl, *, lease_id=0)` returns the identifier etcd chose; the
answer's `ttl` is etcd's decision too — never below the server minimum
(2 seconds by default), so it may exceed what you asked for. Pass
`lease_id` to request a concrete identifier; a duplicate raises
`EtcdRequestError` with `FAILED_PRECONDITION`. The identifier is a plain
number: use it from any client, attach keys with
`kv.put(..., lease=id)`, read the state with
`lease.time_to_live(id, keys=True)` (the attached `keys`, the remaining
`ttl`, the `granted_ttl`; `None` once the lease is gone), list live
leases with `lease.leases()`, renew once with `lease.refresh(id)`.

**Losing the lease.** When the lease is gone — expired, revoked, or
never existed — a `put`, a transaction operation and a `revoke` raise
`EtcdLeaseExpired` (a subclass of `EtcdRequestError` with the code
`NOT_FOUND`), and a renewal stream ends with the same exception. Whatever
the lease protected must be re-acquired, not retried:

```python
import asyncio

import etcd3_rpy
from etcd3_rpy import EtcdLeaseExpired


async def main() -> None:
    async with await etcd3_rpy.AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        grant = await client.lease.grant(60)
        stream = await client.lease.keep_alive(grant.id, interval=1.0)

        async def lose_the_lease() -> None:
            await asyncio.sleep(0.5)
            # Somewhere else, the holder gives the lease up:
            await client.lease.revoke(grant.id)

        loser = asyncio.ensure_future(lose_the_lease())
        try:
            async for renewal in stream:
                print("renewed to", renewal.ttl)
        except EtcdLeaseExpired as exc:
            print("lease lost:", exc.code)
        await loser


asyncio.run(main())
```

A renewal stream keeps renewing whether or not you read its answers.
Stopping it is explicit — `aclose()` / `close()`, the `async with` /
`with` block, or dropping the last reference — and then the lease
expires after its TTL. A lost connection ends the stream with
`EtcdUnavailable` and the library never resumes on its own, like watch;
open a fresh stream when you decide the lease is still yours. Closing
the client does not stop an open renewal stream.

The synchronous client has the same `lease` sub-API: the same methods,
a blocking renewal stream whose `next()` waits with the GIL released,
and the same errors.

### Authenticating

Pass `user` and `password` to `connect`; there is no separate
authentication call. With credentials, `connect` performs the single
`Authenticate` RPC itself, so a wrong password is `EtcdAuthFailed` right
there — and without credentials the connection stays lazy, as below.
The token is the library's business: it is attached to every request,
and when etcd stops accepting it — it expired during an idle period, the
server restarted, or (in the JWT token mode) the access store changed —
the library re-authenticates with the stored credentials and retries
once. You see `EtcdAuthFailed` only when the credentials themselves no
longer work, for example after your user's password changed.

```python
import asyncio

from etcd3_rpy import AsyncClient, EtcdAuthFailed, EtcdRequestError


async def main() -> None:
    # One-time setup from an administrator client: authentication off
    # needs no credentials.
    async with await AsyncClient.connect(["http://127.0.0.1:2379"]) as admin:
        await admin.auth.user_add("root", "rootpw")
        await admin.auth.user_grant_role("root", "root")
        await admin.auth.user_add("app", "appw")
        await admin.auth.role_add("writer")
        await admin.auth.role_grant_permission("writer", b"app/", "READWRITE", prefix=True)
        await admin.auth.user_grant_role("app", "writer")
        await admin.auth.enable()

    # The application connects with its credentials and works under its
    # prefix; anything outside it is `EtcdAuthFailed` PERMISSION_DENIED.
    try:
        async with await AsyncClient.connect(
            ["http://127.0.0.1:2379"], user="app", password="appw"
        ) as app:
            await app.kv.put(b"app/settings", b"v")
            await app.auth.user_list()  # management needs the root role
    except EtcdAuthFailed as exc:
        print("denied:", exc.code)
    except EtcdRequestError as exc:
        print("refused:", exc.code)


asyncio.run(main())
```

Reading back a role shows what etcd stores: `perm_type` (`"READ"`,
`"WRITE"`, `"READWRITE"`, or a decimal number a third-party client
wrote), the `key` and the `range_end` — empty for a single key, the
computed prefix end for a prefix, the zero byte for "every key from the
key". A revocation must repeat the same key and range end the grant
computed. Repeated `enable()`/`disable()` are not errors, and after
`disable()` even a credentialed `connect` is refused with
`FAILED_PRECONDITION` — the Authenticate RPC is off with everything else.

The renewal stream re-authenticates on its own, too: when etcd refuses a
renewal because the token is stale, the library opens a fresh stream
silently. It ends with `EtcdAuthFailed` only when the credentials are no
longer valid or the client is closed. A watch denied by access control
raises in the `watch` call itself — a stream is never returned silently.

Over `https://` endpoints (next section) the same credentials travel
encrypted.

### Connecting over TLS

An `https://` endpoint connects over TLS; `http://` or a bare address
stays plaintext — the scheme decides, not the arguments. The server
certificate is always verified: against `ca_cert` when given, against
the system trust store otherwise, and against the endpoint address or
`server_name`. There is no way to turn the verification off.

```python
import asyncio

from etcd3_rpy import AsyncClient


async def main() -> None:
    # ca_cert names the PEM file of the CA that signed the etcd
    # certificate; without it the system trust store verifies the server.
    async with await AsyncClient.connect(
        ["https://127.0.0.1:2379"], ca_cert="ca.pem"
    ) as client:
        await client.kv.put(b"tls", b"ok")
        stored = await client.kv.get(b"tls")
        assert stored is not None and stored.value == b"ok"


asyncio.run(main())
```

A failed handshake raises `EtcdUnavailable` with the cause in the
message: `invalid peer certificate: UnknownIssuer` — the certificate is
not signed by your `ca_cert` (or you forgot it); `certificate not valid
for name ...` — the endpoint address is not in the certificate (set
`server_name` when etcd sits behind an IP address or a proxy);
`certificate expired`; `tls handshake eof` — that etcd is not speaking
TLS at all; `received fatal alert: CertificateRequired` — the server
checks client certificates and you did not present one. Mistakes in the
arguments themselves — a missing file, a key that does not match the
certificate, TLS arguments on a plaintext address — raise
`EtcdInvalidArgument` from `connect` before anything touches the network.

A client certificate is also a way in. On a cluster that checks client
certificates, the CN of a verified certificate acts as the etcd user
name — no password, no token:

```python
import asyncio

from etcd3_rpy import AsyncClient


async def main() -> None:
    # One-time setup as root (the CN of the certificate names the user):
    # auth is still off here, so the certificate only proves the channel.
    async with await AsyncClient.connect(
        ["https://127.0.0.1:2379"],
        ca_cert="ca.pem",
        cert="admin.pem",
        key="admin-key.pem",
    ) as admin:
        await admin.auth.user_add("root", "rootpw")
        await admin.auth.user_grant_role("root", "root")
        # A user that can only log in with a certificate.
        await admin.auth.user_add("app")
        await admin.auth.role_add("writer")
        await admin.auth.role_grant_permission("writer", b"app/", "READWRITE", prefix=True)
        await admin.auth.user_grant_role("app", "writer")
        await admin.auth.enable()

    # The application logs in with its own certificate: the CN is the
    # user, and its roles decide the rights.
    async with await AsyncClient.connect(
        ["https://127.0.0.1:2379"],
        ca_cert="ca.pem",
        cert="client.pem",
        key="client-key.pem",
    ) as app:
        await app.kv.put(b"app/settings", b"v")


asyncio.run(main())
```

The user a certificate logs in as is created without a password —
`user_add("app")` with no second argument. Such a user cannot log in by
password, and `user_change_password` does not change that: etcd keeps it
certificate-only.

### Cluster and maintenance

`client.cluster` shows and changes the membership; `client.maintenance`
serves the health of the members and their databases.

```python
import asyncio
from etcd3_rpy import AsyncClient


async def main() -> None:
    async with await AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        for member in await client.cluster.member_list():
            print(member.id, member.name, member.peer_urls, member.client_urls)

        # Without `endpoint` one of the connect addresses answers; with
        # it — that exact member, spelled as one of the addresses above.
        status = await client.maintenance.status()
        print(status.version, status.db_size, status.db_size_in_use, status.errors)
        status = await client.maintenance.status(endpoint="http://127.0.0.1:2379")
        print("the leader is", status.leader)


asyncio.run(main())
```

The calls that work on one member's database — `defragment`, `snapshot`,
`hash_kv` — address it with the same keyword. A member that never
started carries an empty name and no client URLs; a new member is
registered with `member_add` and started by you against the peer URLs
you registered (`member_add` returns the identifier etcd assigned), a
learner joins with `learner=True` and votes after `member_promote`, a
moved member is re-pointed with `member_update` and restarted by you,
and `member_remove` makes its process exit on its own. The addresses
you passed to `connect` never change by themselves — after a membership
change, create a client with the addresses you want. etcd also refuses a
membership change for five seconds after a start, a change or a leader
election (`EtcdUnavailable` with "unhealthy cluster") — retry it.

```python
import asyncio
import tempfile

from etcd3_rpy import AsyncClient


async def main() -> None:
    async with await AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        # The chunks written one after another form the database file the
        # etcd tools accept (`etcdutl snapshot restore`); the last 32
        # bytes are the SHA-256 of everything before them.
        with tempfile.TemporaryFile() as file:
            async for chunk in await client.maintenance.snapshot():
                file.write(chunk)
            print(file.tell(), "bytes")

        marker = await client.kv.put(b"doc/hash", b"point")
        answer = await client.maintenance.hash_kv(marker.header.revision)
        print(answer.hash, answer.compact_revision)

        leader = await client.maintenance.status()
        await client.maintenance.move_leader(leader.header.member_id)


asyncio.run(main())
```

Two members agree when their `hash_kv` answers agree on `hash` and
`compact_revision` — a compaction changes the hash of the same revision.

When a database crosses its quota, writes fail with
`RESOURCE_EXHAUSTED` and etcd raises a `NOSPACE` alarm; reads keep
working. Disarming the alarm does not free anything — the next write
raises it again — so the way back is: delete what you do not need,
`compact`, `defragment`, then disarm. `disarm_alarm(alarm)` disarms one
alarm; `disarm_alarm()` disarms every active one by one, because etcd
silently ignores a request for "all members, all types". The rebuilds —
defragmentation, the snapshot, `hash_kv` — need the `root` role; the
status, the member list and the alarm list need only an identity.

```python
import asyncio
from etcd3_rpy import AsyncClient


async def main() -> None:
    async with await AsyncClient.connect(["http://127.0.0.1:2379"]) as client:
        alarms = await client.maintenance.alarms()
        for alarm in alarms:
            print(alarm.member_id, alarm.alarm)
        if alarms:
            await client.maintenance.disarm_alarm(alarm=alarms[0])


asyncio.run(main())
```

`hash` (the whole-database hash etcd marks as testing-only) and
`downgrade` are not in the API. The maintenance operations address one
member directly: behind a load balancer or a proxy, `endpoint` may
reach a different member than you intend.

### Migrating from python-etcd3

The compatibility layer lives under the old project's name — the import
name `etcd3` belongs to the old clients themselves, which keep working
side by side with this library. Code written for python-etcd3 0.12.0
changes only its import lines:

```python
from etcd3_rpy.compat import python_etcd3 as etcd3
from etcd3_rpy.compat.python_etcd3 import Etcd3Client, Lock
from etcd3_rpy.compat.python_etcd3.transactions import Put
from etcd3_rpy.compat.python_etcd3.events import PutEvent
from etcd3_rpy.compat.python_etcd3 import exceptions

assert callable(etcd3.client)
assert issubclass(exceptions.ConnectionFailedError, etcd3.Etcd3Exception)
```

Everything else keeps working: the tuple reads, the comparison-operator
transactions, the three watch forms, the lease and lock objects, the
members and the maintenance calls — every one of them runs through this
library's synchronous client and its Rust core:

```python
from etcd3_rpy.compat import python_etcd3 as etcd3

etcd = etcd3.client(host="127.0.0.1", port=2379)

etcd.put("/doot/key", "hello")
value, metadata = etcd.get("/doot/key")
assert value == b"hello" and metadata.version == 1

succeeded, _ = etcd.transaction(
    compare=[etcd.transactions.value("/doot/key") == "hello"],
    success=[etcd.transactions.put("/doot/key", "changed")],
)
assert succeeded

lease = etcd.lease(60)
etcd.put("/doot/leased", "v", lease=lease)
lease.refresh()
lease.revoke()

with etcd.lock("/doot/lock", ttl=30) as lock:
    assert lock.is_acquired()

etcd.close()
```

Watches keep all three forms:

```python
from etcd3_rpy.compat import python_etcd3 as etcd3

etcd = etcd3.client(host="127.0.0.1", port=2379)
etcd.put("/doot/watch", "first")

events, cancel = etcd.watch("/doot/watch", prev_kv=True)
etcd.put("/doot/watch", "second")
event = next(events)
assert event.value == b"second" and event.prev_value == b"first"
cancel()

seen = []
watch_id = etcd.add_watch_callback("/doot/watch", seen.append)
etcd.put("/doot/watch", "third")
import time

deadline = time.monotonic() + 5
while not seen and time.monotonic() < deadline:
    time.sleep(0.05)
etcd.cancel_watch(watch_id)
assert seen and seen[0].events[0].value == b"third"
etcd.close()
```

Status and the snapshot, written to a file the etcd tools accept:

```python
import hashlib
import tempfile

from etcd3_rpy.compat import python_etcd3 as etcd3

etcd = etcd3.client(host="127.0.0.1", port=2379)

status = etcd.status()
assert status.version.startswith("3.")
assert status.leader is not None

with tempfile.TemporaryFile() as file_obj:
    etcd.snapshot(file_obj)
    file_obj.seek(0)
    data = file_obj.read()
    assert len(data) > 32
    assert hashlib.sha256(data[:-32]).digest() == data[-32:]

etcd.close()
```

The `timeout` argument of the client bounds every blocking operation: a
call that outlives it raises `ConnectionTimeoutError` while the call
itself finishes in the background. Iterating a running watch is never
time-limited.

**Differences from python-etcd3 0.12.0** — each one deliberate, the
upstream behaviour it replaces measured on etcd 3.5:

| In python-etcd3 | Here |
| --- | --- |
| `limit`, `revision`, `count_only`, `min_*`/`max_*` accepted and silently ignored | they work, and `get` accepts them too |
| a transaction branch of `None` dies with `TypeError` | an omitted branch means "no operations" |
| `put(..., prev_kv=True)` answers an empty protobuf message | `prev_kv` is `None` when the key was new |
| `watch_once` on a compacted revision dies with `AttributeError` | `RevisionCompactedError` with `compacted_revision` |
| `watch()` after `close()` hangs forever | an error, immediately |
| `disarm_alarm()` only disarms a synthetic member-0 alarm | every active alarm is disarmed, as the old documentation promised |
| certificate arguments without `ca_cert` silently stay plaintext | they turn TLS on, verified against the system roots |
| a contended `Lock.acquire()` dies with `TypeError` on tenacity ≥ 7 | the retry loop is plain Python; it works |
| raw `grpc.RpcError` for everything else | native error classes with `code` and `message`, catchable under the old names too |
| `to_bytes(42)` dies with `AttributeError` inside `encode` | `TypeError` naming the type |
| `Lock("name")` without a client fails later with `AttributeError` | `ValueError` at creation |

Not carried over: `hash()` and `create_alarm()` (absent from this
library's core), `client.watcher` and the `Watcher` machinery, the
protobuf modules (`etcdrpc` carries only the enum constants),
`EtcdTokenCallCredentials`, any effect of `grpc_options`, and the
`WatchResponse` progress notifications (`progress_notify` is accepted
and has no effect — the native stream carries events only).

### Migrating from etcd3-py

The second old client, [etcd3-py](https://github.com/revolution1/etcd3-py)
(`pip install etcd3-py`, unreleased since 2019), has two clients of its own:
the synchronous `etcd3.Client` and the asynchronous `etcd3.AioClient`. The
compatibility layer keeps both forms — the sync one on this library's
synchronous client, the async one on its async client — and the old
responses, exceptions and utilities. Code written for etcd3-py 0.1.6
changes only its import lines:

```python
from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py import Client, AioClient, EventType
from etcd3_rpy.compat.etcd3_py.errors import ErrCompacted
from etcd3_rpy.compat.etcd3_py.stateful.watch import Watcher

assert etcd3.__version__ == "0.1.6"  # the mirrored release
assert EventType.PUT.value == "PUT"
```

Every call runs through this library's bridge; the answers are the
gateway-shaped models the old client produced — classes named after the
swagger definitions, attributes by the gateway names, `in` and iteration
over the fields the server actually sent:

```python
from etcd3_rpy.compat import etcd3_py as etcd3

etcd = etcd3.Client("127.0.0.1", 2379)

etcd.put("doot/key", "hello")
r = etcd.range("doot/key")
assert r.kvs[0].value == b"hello" and r.kvs[0].version == 1
assert "kvs" in r and r.count == 1

r = etcd.txn(
    compare=[{"result": "EQUAL", "target": "VALUE", "key": "doot/key", "value": "hello"}],
    success=[{"request_put": {"key": "doot/key", "value": "changed"}}],
    failure=[],
)
assert r.succeeded is True

lease = etcd.lease_grant(60)
etcd.put("doot/leased", "v", lease=lease.ID)
etcd.lease_keep_alive_once(lease.ID)
etcd.lease_revoke(lease.ID)

with etcd.Lock("doot-lock", lock_ttl=30) as lock:
    assert lock.is_acquired

etcd.close()
```

The utilities keep their upstream forms: `Txn` with comparison operators,
`Watcher` with callbacks and filters (and a reconnection that survives an
etcd restart), `Lease` with the keep-alive thread, `Lock` with the
reentrant modes:

```python
from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py.stateful.lock import EtcdLockAcquireTimeout

etcd = etcd3.Client("127.0.0.1", 2379)
etcd.put("doot/key", "changed")

txn = etcd.Txn()
assert txn.If(txn.key("doot/key").value == "changed").Then(txn.put("doot/key", "via-txn")).commit().succeeded

watcher = etcd.Watcher(key="doot/key", max_retries=3)
event = watcher.watch_once(timeout=0.2)
assert event is None  # nothing matched within the timeout

watcher.stop()
etcd.close()
```

The async form mirrors it, coroutines and async streams; `Watcher`,
`Lease`, `Lock` and `Txn` stay with the synchronous client, exactly as
upstream had them:

```python
import asyncio

from etcd3_rpy.compat import etcd3_py as etcd3


async def main() -> None:
    aio = etcd3.AioClient("127.0.0.1", 2379)
    async with aio:
        await aio.put("doot/async", "hello")

        r = await aio.range("doot/async")
        assert r.kvs[0].value == b"hello"

        stream = aio.watch_create(key="doot/async")
        async with stream:
            confirmed = await stream.__anext__()
            assert confirmed.created is True  # the gateway confirms first
            await aio.put("doot/async", "again")
            response = await stream.__anext__()
            assert response.events[0].kv.value == b"again"


asyncio.run(main())
```

The exceptions derive from both trees: every `Err*` class the old client
had also inherits this library's native class of the same gRPC code, so
old `except etcd3.errors.ErrCompacted` and new `except EtcdRequestError`
catch the same exception. The network failures that used to surface as
`requests`/`aiohttp` exceptions come as `ConnectionFailedError` and
`ConnectionTimeoutError`:

```python
from etcd3_rpy.compat import etcd3_py as etcd3
from etcd3_rpy.compat.etcd3_py.errors import ConnectionFailedError, ErrCompacted
from etcd3_rpy.exceptions import EtcdRequestError

assert issubclass(ErrCompacted, EtcdRequestError)
assert issubclass(ConnectionFailedError, etcd3.errors.Etcd3Exception)
```

Differences to know about, all deliberate:

- **Credentials at construction.** `username=` and `password=` authenticate
  right away; a refused identity raises `ErrAuthFailed` in the constructor.
  `token=` is refused with an explanation — the token stays inside the
  bridge, which renews it. `auth()` switches the identity by reconnecting.
- **UTF-8 everywhere.** The old client encoded strings as latin-1 and
  failed on everything beyond it; this layer encodes UTF-8.
- **No network at construction.** Without credentials the constructor does
  not reach etcd (the old one probed `/version` and died on a dead server
  with an `AttributeError`); the failure arrives at the first call.
- **Calls after `close()` raise `EtcdRuntimeError`** — the old client kept
  "working" on a closed transport.
- **The TLS check cannot be turned off.** `verify=` names a CA file or
  defaults to the system roots; `verify=False` still verifies. Give the
  endpoint the `https://` scheme (or pass `cert=` for a client
  certificate — that implies TLS).
- **`role_revoke_permission` works.** The old client answered
  `ErrUnknownError` "illegal base64 data" on it since etcd 3.3.
- **Answers without a server header carry a refreshed one.** The bridge
  returns no header for the lease, member, auth and alarm operations; the
  layer reads the status right before the call and attaches that header.
- **The `Watcher` survives a stopped etcd.** Reconnection spends
  `max_retries` attempts (`-1` — unlimited, the default) while etcd is
  unreachable; the very first creation still fails at once, as upstream.
- **A client `timeout` bounds the wait, not the operation.** A timed-out
  call raises `ConnectionTimeoutError` and finishes in the background.
- **`__version__` mirrors the release.** It reads `0.1.6`, the old client
  this layer reproduces.

Not provided — the bridge has no such operations:

| etcd3-py | Instead |
| --- | --- |
| `lock()` / `unlock()` (the server-side v3lock service) | the `Lock` utility |
| `hash()` (the old RPC returns a different number than `hash_kv`) | the native `client.maintenance.hash_kv(revision)` |
| `alarm_activate`, `alarm(..., ACTIVATE)` | `alarm_get` and `alarm_deactivate` |
| `authenticate()` | not needed: pass `username=`/`password=` to the constructor |
| raw `call_rpc()`, `watch()`, `watch_cancel()`, `lease_keep_alive(data)` | the shaped methods of the same names without the raw payloads |
| `metrics()`, `metrics_raw()` | scrape `http://<member>:2379/metrics` yourself |
| `key_exists`, `prefix_count` | `range(key, count_only=True).count` |
| `swagger_helper`, `swaggerdefs` | — |

### Errors

Every error derives from `EtcdError`, so one handler catches anything the
library can raise. Branch by class, and by `code` for the status errors:

| Exception | Base classes | When |
| --- | --- | --- |
| `EtcdUnavailable` | `EtcdError` | etcd is not reachable over the network, or the TLS handshake failed — the cause is in the message; a member being removed answers "raft: stopped" while it shuts down, and etcd calls a cluster with a member down "unhealthy cluster" |
| `EtcdWatchInterrupted` | `EtcdUnavailable` | the watch stream was cut; `resume_revision` says where to continue |
| `EtcdAuthFailed` | `EtcdStatusError` | identity or access: rejected credentials (`INVALID_ARGUMENT`), a refused token, permission denied (`PERMISSION_DENIED`), a maintenance call without the `root` role or without an identity (the status code differs by etcd line — see [etcd version differences](#etcd-version-differences)), auth is off (`FAILED_PRECONDITION`) |
| `EtcdRequestError` | `EtcdStatusError` | etcd refused the request; `code` and `message` carry the gRPC status |
| `EtcdLeaseExpired` | `EtcdRequestError` | the lease is gone (expired, revoked or unknown): stop and re-acquire whatever it protected |
| `EtcdServerError` | `EtcdStatusError` | etcd failed on its own side |
| `EtcdWatchCancelled` | `EtcdError` | etcd cancelled the watcher; `reason` carries its text |
| `EtcdCompacted` | `EtcdWatchCancelled` | the watched history is compacted; `compact_revision` is the minimum kept revision |
| `EtcdInvalidArgument` | `EtcdError`, `ValueError` | a bad argument was passed to the call |
| `EtcdRuntimeError` | `EtcdError`, `RuntimeError` | the library's own state: forked child, closed client |
| `RustPanic` | `Exception` | a bug in the library: please report it |

Status codes are gRPC code name strings, e.g. `err.code == "RESOURCE_EXHAUSTED"`.

### Three things to know

- **`connect` is lazy without credentials.** No traffic happens until the
  first operation; a dead etcd shows up as `EtcdUnavailable` there, and
  the same client keeps working once etcd is back. With `user` and
  `password`, `connect` authenticates immediately — rejected credentials
  fail right there.
- **Fork is not supported.** A process created by `fork` after a client or
  the runtime was initialized cannot use them: operations raise
  `EtcdRuntimeError` instead of hanging. Create fresh clients in the child.
- **Without `endpoint` a random member answers.** The connection spreads
  its calls over the addresses you gave it; `status()`, `defragment()`,
  `hash_kv()` and `snapshot()` act on whichever member answered. Pass
  `endpoint=` — one of the `connect` addresses, spelled exactly the same —
  when the operation must reach that member; behind a load balancer that
  is the only way to be sure.

## Status

- KV: `put` with `lease`/`prev_kv`/`ignore_value`/`ignore_lease`, point
  `get` with `revision`/`serializable`, ranged `get_range` with paging,
  sorting, response shapes and revision filters, `delete` (one key,
  range or prefix, with `prev_kv`), `compact` with `physical`, and
  transactions: `txn` with compares over every key field, both branches,
  nested transactions and the whole-branch atomicity.
- Watch: a key, a range or a prefix, from a revision, with `prev_kv` and
  server-side filters; async and sync streams, confirmed creation,
  explicit resume after a break, compaction as a distinct error.
- Lease: `grant` with a requested identifier, `revoke` with the attached
  keys, `time_to_live` with `keys`, `leases`, one-shot `refresh`, and a
  background `keep_alive` stream that renews without touching Python; a
  lost lease is `EtcdLeaseExpired` on both clients.
- Auth: credentials at `connect` with automatic token renewal, and the
  `auth` sub-API — enabling and disabling authentication, users, roles
  and permissions on both clients.
- TLS: `https://` endpoints with `ca_cert`, a client `cert`/`key` pair
  and `server_name` on both clients; certificate login for passwordless
  users.
- Cluster and maintenance: the `cluster` sub-API — the membership with
  learners — and the `maintenance` sub-API — `status`, `defragment`, the
  snapshot stream, `hash_kv`, alarms and the leadership hand-over, with
  per-member addressing through `endpoint`, on both clients.
- Compatibility: the `python-etcd3` shim ships in
  `etcd3_rpy.compat.python_etcd3` and the `etcd3-py` shim in
  `etcd3_rpy.compat.etcd3_py` — sync and async forms for the second one.
  See the migration sections above and the changelog.
- Supported versions: Python 3.12, 3.13, 3.14; etcd 3.5, 3.6 and 3.7 —
  see the differences below before branching on error codes.

### etcd version differences

The library speaks the same gRPC protocol to every supported line, and
the exception classes stay the same. A few server refusals carry a
different status code or message text depending on the line the cluster
runs; this table is everything user code may need to branch on:

| Behavior | etcd 3.5 | etcd 3.6, 3.7 |
| --- | --- | --- |
| A learner refuses `defragment` | `EtcdUnavailable` | `EtcdRequestError`, code `FAILED_PRECONDITION` |
| Maintenance refused to a plain user | `EtcdAuthFailed`, code `UNKNOWN` | `EtcdAuthFailed`, code `PERMISSION_DENIED` |
| Maintenance call without an identity | `EtcdAuthFailed`, code `UNKNOWN` | `EtcdAuthFailed`, code `INVALID_ARGUMENT` |

The refusal messages differ the same way: 3.5 phrases them as
`auth: …`, the newer lines as `etcdserver: …`. Matching on the message
should use the shared tail: `permission denied`, `user name is empty`,
`rpc not supported for learner` — those tails are identical across the
lines. In the `etcd3-py` shim the plain-user maintenance refusal surfaces
as `ErrPermissionDenied` on the newer lines — the class upstream raises
for that message — instead of `ErrUnknownError`.

### Performance

Measured on the released wheel: `etcd3-rpy==0.1.0` from PyPI against
the released `python-etcd3==0.12.0` (the `etcd3` distribution) and
`etcd3-py==0.1.6`, in one environment (Linux arm64 container, 12
vCPUs, etcd 3.5.36 reached the same way by every client). Each figure
is the median of five runs after a warm-up. Absolute numbers describe
that machine; the comparisons hold row by row.

| Scenario | etcd3-rpy 0.1.0 | python-etcd3 0.12.0 | etcd3-py 0.1.6 (HTTP gateway) |
| --- | --- | --- | --- |
| `get`, serial — p50 / p95 | 0.61 / 0.70 ms | 0.41 / 0.48 ms | 1.23 / 1.45 ms |
| `put`, serial — p50 / p95 | 0.61 / 0.96 ms | 0.43 / 0.76 ms | 1.25 / 1.70 ms |
| `get`, 10 000 calls, max concurrency | 9 822 ops/s (`asyncio.gather`) | 5 001 ops/s (32 threads) | 936 ops/s (32 threads) |
| the same with a thread busy in pure Python | 8 238 ops/s (84%) | 38 ops/s (<1%) | 483 ops/s (52%) |
| watch, 50 000 events | ≥ 100 000 events/s | ≥ 100 000 events/s | 3 273 events/s |
| watch with a thread busy in pure Python | ≥ 100 000 events/s | 6 705 events/s | 1 472 events/s |
| `get`, serial over TLS — p50 / p95 | 0.69 / 0.82 ms | 0.50 / 0.59 ms | 1.33 / 1.63 ms |
| `get`, 10 000 calls over TLS | 9 258 ops/s (`asyncio.gather`) | 4 427 ops/s (32 threads) | 858 ops/s (32 threads) |

Latency rows show p50 and p95 of 2 000 serial calls (the p99 values and
the raw runs live in the project's benchmark record).

Single-call latency belongs to `python-etcd3` — its blocking client has
the shortest path to the server, on reads and on writes alike; that row
is a reference point, not the argument. A production write goes through
quorum and fsync, milliseconds where a ~0.2 ms client difference is
noise. Both competitors are also unmaintained — python-etcd3 0.12.0
shipped in March 2020, etcd3-py 0.1.6 in May 2019 — so they are
compared here as released artifacts, not as moving targets. The
concurrency gap is not about thread count either: both clients are
GIL-bound on the Python side of every call, and the ~2× reflects how
much Python work each call carries.

Where the architectures diverge is a busy interpreter. With another
thread spinning in pure Python, `python-etcd3` collapses to 38 ops/s
and its watch iterator falls from ~100 000 to 6 705 events/s — every
delivered event needs the GIL for its Python-side dispatch.
`etcd3-rpy` keeps 84% of its throughput and its watch rate does not
move (it still matches the paced feed under the same spinner): the
read task lives in Rust, and only the delivery of results touches
Python. `etcd3-py` trails on both rows even without a spinner — the
HTTP-gateway round trip and the callback dispatch are pure Python.
`etcd3-rpy` is also the only client here where async is the primary,
native-gRPC API — etcd3-py's async client still pays the HTTP-gateway
round trip.

The watch rows are a paced producer feeding ~100 000 events/s into a
live stream; the producer emits in bursts, so a catch-up burst at
stream start can briefly exceed the nominal rate — hence the `≥`.
A watcher that falls behind receives catch-up events in batches capped
by the 4 MB gRPC message limit every client enforces — so no client of
this ecosystem can honestly claim a faster watch feed.

The TLS rows pay ~6% (`etcd3-rpy`), ~12% (`python-etcd3`) and ~8%
(`etcd3-py`) of throughput for the handshake-verified connection;
per-call latency over a persistent TLS connection keeps its
single-call shape.

## Development

All development happens inside a dev container. The only host requirements
are Docker and `make`: the Rust toolchain (pinned), Python 3.12, 3.13 and
3.14, `uv`, `maturin` and the `docker` CLI all live in the image
([Dockerfile](Dockerfile)).

- VS Code: "Reopen in Container" (see [.devcontainer](.devcontainer)).
- Anywhere else: `make dev` — a shell in the same container via `docker compose`.

Every `make` target runs inside that container:

| Target | What it does |
| --- | --- |
| `make dev` | interactive shell |
| `make build` | Rust build, sdist and wheel of the container platform |
| `make test` | cargo tests plus Python tests on 3.12, 3.13 and 3.14 (unit, lifecycle, doctest) |
| `make test-integration` | integration and lifecycle tests against etcd in a test container (needs Docker; etcd 3.5.37 by default, `ETCD_IMAGE` picks the line) |
| `make lint` | rustfmt check and clippy, warnings are errors |
| `make format` | format all Rust code |
| `make stubs` | regenerate the committed type stubs for the native module |
| `make bench` | run the benchmarks |
| `make semver` | cargo-semver-checks for the core crate |
| `make ci` | every check above in one pass |

### Supported versions

- Python: 3.12, 3.13, 3.14 (full test matrix).
- etcd: 3.5, 3.6, 3.7. The tests pin the latest patch release of each
  line (`tests/_etcd.py`, override with the `ETCD_IMAGE` variable).

### Quality gates

CI runs on GitHub Actions for every push to `main` and every pull
request: lint, build and stub check, mypy, the cargo tests, the unit,
lifecycle and doctest suites on Python 3.12, 3.13 and 3.14, and the
integration suites in containers — Python 3.12, 3.13 and 3.14 against
etcd 3.5, plus etcd 3.6 and 3.7 on Python 3.12 (the axes are decoupled:
server behaviour does not depend on the interpreter) — then
`cargo-semver-checks` and a benchmark compile (see
[.github/workflows](.github/workflows/)).
`main` is a protected branch: changes merge through pull requests and
only after every check is green. `make ci` runs the same gates locally
against the default etcd image.
