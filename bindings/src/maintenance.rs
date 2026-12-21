//! The maintenance sub-API of both clients: the status of a member, the
//! database maintenance operations, the alarms and the snapshot stream.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use etcd3_rpy_core::error::Error as CoreError;
use etcd3_rpy_core::model::{
    Alarm as CoreAlarm, HashKVResponse as CoreHashKv, Status as CoreStatus,
};
use etcd3_rpy_core::snapshot::SnapshotStream as CoreSnapshotStream;
use pyo3::exceptions::PyStopIteration;
use pyo3::prelude::*;
use pyo3::types::PyBytes;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::member_id_of;
use crate::kv::ResponseHeader;
use crate::runtime::block_on_detached;

/// The status of the member that answered: its version of etcd, the
/// sizes of its database, the leader it sees, the raft progress and the
/// active alarms as etcd's own texts.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Status {
    inner: CoreStatus,
}

impl From<CoreStatus> for Status {
    fn from(inner: CoreStatus) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Status {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    /// The etcd version of the member.
    #[getter]
    fn version(&self) -> &str {
        &self.inner.version
    }

    /// The size of the database file in bytes.
    #[getter]
    fn db_size(&self) -> i64 {
        self.inner.db_size
    }

    /// The size the database actually uses: the difference `defragment`
    /// returns to the disk.
    #[getter]
    fn db_size_in_use(&self) -> i64 {
        self.inner.db_size_in_use
    }

    /// The identifier of the member this member sees as the leader.
    #[getter]
    fn leader(&self) -> u64 {
        self.inner.leader
    }

    #[getter]
    fn raft_index(&self) -> u64 {
        self.inner.raft_index
    }

    #[getter]
    fn raft_applied_index(&self) -> u64 {
        self.inner.raft_applied_index
    }

    #[getter]
    fn raft_term(&self) -> u64 {
        self.inner.raft_term
    }

    /// The active alarms as etcd's own texts, one per alarm.
    #[getter]
    fn errors(&self) -> Vec<String> {
        self.inner.errors.clone()
    }

    /// Whether the member is a learner — outside the quorum, no vote.
    #[getter]
    fn is_learner(&self) -> bool {
        self.inner.is_learner
    }

    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, Status>>() {
            Ok(other) => self.inner == other.inner,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "Status(version={:?}, db_size={}, db_size_in_use={}, leader={}, raft_index={}, \
             raft_applied_index={}, raft_term={}, errors={:?}, is_learner={})",
            self.inner.version,
            self.inner.db_size,
            self.inner.db_size_in_use,
            self.inner.leader,
            self.inner.raft_index,
            self.inner.raft_applied_index,
            self.inner.raft_term,
            self.inner.errors,
            self.inner.is_learner
        )
    }
}

/// The hash of all keys up to a revision, as `hash_kv` returns it. Two
/// members agree when both the hash and the compaction boundary agree.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct HashKVResponse {
    inner: CoreHashKv,
}

impl From<CoreHashKv> for HashKVResponse {
    fn from(inner: CoreHashKv) -> Self {
        Self { inner }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl HashKVResponse {
    #[getter]
    fn header(&self) -> ResponseHeader {
        ResponseHeader::new(self.inner.header)
    }

    /// The hash of the keys up to the requested revision.
    #[getter]
    fn hash(&self) -> u32 {
        self.inner.hash
    }

    /// The compaction boundary of the moment: `-1` before any compaction.
    #[getter]
    fn compact_revision(&self) -> i64 {
        self.inner.compact_revision
    }

    /// Equal answers agree on the hash and the compaction boundary — the
    /// two fields the spec compares members by. The headers are not part
    /// of the agreement: they name whichever member answered.
    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, HashKVResponse>>() {
            Ok(other) => {
                self.inner.hash == other.inner.hash
                    && self.inner.compact_revision == other.inner.compact_revision
            }
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "HashKVResponse(hash={}, compact_revision={})",
            self.inner.hash, self.inner.compact_revision
        )
    }
}

/// An alarm of the cluster: the member it was raised on and the type, as
/// the protocol names it — `NOSPACE`, `CORRUPT`, or the decimal string of
/// a type this version of the library does not know.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Alarm {
    #[pyo3(get)]
    member_id: u64,
    #[pyo3(get)]
    alarm: String,
}

impl From<&CoreAlarm> for Alarm {
    fn from(alarm: &CoreAlarm) -> Self {
        Self {
            member_id: alarm.member_id,
            alarm: alarm.alarm.clone(),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Alarm {
    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, Alarm>>() {
            Ok(other) => self.member_id == other.member_id && self.alarm == other.alarm,
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "Alarm(member_id={}, alarm={:?})",
            self.member_id, self.alarm
        )
    }
}

/// The snapshot stream of the async client: one `__anext__` is one chunk
/// of the database file, the last one carries its SHA-256. Dropping the
/// stream cancels the download.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct AsyncSnapshotStream {
    inner: Arc<CoreSnapshotStream>,
}

impl AsyncSnapshotStream {
    fn from_core(stream: CoreSnapshotStream) -> Self {
        Self {
            inner: Arc::new(stream),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncSnapshotStream {
    fn __aiter__(&self) -> Self {
        self.clone()
    }

    /// The next chunk of the snapshot; a cut or a refusal surfaces from
    /// the iteration, and the stream ends with it.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[builtins.bytes]",
        imports = ("typing"),
    ))]
    fn __anext__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let module = py.import("etcd3_rpy._snapshot")?;
        let helper = module.getattr("next_chunk")?;
        helper.call1((self.clone(),))
    }
}

/// The snapshot stream of the synchronous client: an ordinary iterator of
/// `bytes` chunks.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct SnapshotStream {
    inner: Arc<CoreSnapshotStream>,
}

impl SnapshotStream {
    fn from_core(stream: CoreSnapshotStream) -> Self {
        Self {
            inner: Arc::new(stream),
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl SnapshotStream {
    fn __iter__(&self) -> Self {
        self.clone()
    }

    /// The next chunk of the snapshot; `StopIteration` at the end, the
    /// same errors as the async stream otherwise.
    fn __next__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyBytes>> {
        let inner = self.inner.clone();
        match block_on_detached(py, async move { inner.next_chunk().await }) {
            Ok(Some(chunk)) => Ok(PyBytes::new(py, &chunk)),
            Ok(None) => Err(PyStopIteration::new_err(())),
            Err(err) => Err(err),
        }
    }
}

/// Maintenance operations of the async client.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct AsyncMaintenance {
    core: Arc<CoreClient>,
}

impl AsyncMaintenance {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncMaintenance {
    /// The status of the member that answered. Without `endpoint` it is
    /// one of the `connect` addresses, chosen by the connection; with it —
    /// that exact member, spelled as one of the addresses given to
    /// `connect`.
    #[pyo3(signature = (*, endpoint = None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[Status]",
        imports = ("typing"),
    ))]
    fn status<'py>(&self, py: Python<'py>, endpoint: Option<&str>) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        future_into_py(py, async move {
            core.status(endpoint.as_deref()).await.map(Status::from)
        })
    }

    /// Rebuild the database of the addressed member, returning the freed
    /// space to the disk. The member serves no requests while the
    /// operation runs: calls to it finish once it is over.
    #[pyo3(signature = (*, endpoint = None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[None]",
        imports = ("typing"),
    ))]
    fn defragment<'py>(
        &self,
        py: Python<'py>,
        endpoint: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        future_into_py(py, async move {
            core.defragment(endpoint.as_deref()).await?;
            // A bare `()` crosses the bridge as an empty tuple; the
            // caller is promised `None`.
            Ok::<Option<()>, CoreError>(None)
        })
    }

    /// The snapshot of the addressed member's database as a stream of
    /// chunks; written one after another they form the database file the
    /// etcd tools accept.
    #[pyo3(signature = (*, endpoint = None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[AsyncSnapshotStream]",
        imports = ("typing"),
    ))]
    fn snapshot<'py>(
        &self,
        py: Python<'py>,
        endpoint: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        future_into_py(py, async move {
            core.snapshot(endpoint.as_deref())
                .await
                .map(AsyncSnapshotStream::from_core)
        })
    }

    /// The hash of all keys up to `revision` inclusive, as the addressed
    /// member computes it, with the compaction boundary of the moment.
    #[pyo3(signature = (revision, *, endpoint = None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[HashKVResponse]",
        imports = ("typing"),
    ))]
    fn hash_kv<'py>(
        &self,
        py: Python<'py>,
        revision: i64,
        endpoint: Option<&str>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        future_into_py(py, async move {
            core.hash_kv(revision, endpoint.as_deref())
                .await
                .map(HashKVResponse::from)
        })
    }

    /// The active alarms of the cluster.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[Alarm]]",
        imports = ("typing"),
    ))]
    fn alarms<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        future_into_py(py, async move {
            let alarms = core.alarms().await?;
            Ok(alarms.iter().map(Alarm::from).collect::<Vec<Alarm>>())
        })
    }

    /// Disarm `alarm` — the exact member and type pair etcd raised — or,
    /// without one, every active alarm one by one; returns the alarms
    /// etcd reported as disarmed. Disarming does not free any space:
    /// while the database is over its quota the next write raises
    /// `NOSPACE` again.
    #[pyo3(signature = (*, alarm = None))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[Alarm]]",
        imports = ("typing"),
    ))]
    fn disarm_alarm<'py>(
        &self,
        py: Python<'py>,
        alarm: Option<&Alarm>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        let alarm = alarm.map(|alarm| CoreAlarm {
            member_id: alarm.member_id,
            alarm: alarm.alarm.clone(),
        });
        future_into_py(py, async move {
            let disarmed = core.disarm_alarm(alarm.as_ref()).await?;
            Ok(disarmed.iter().map(Alarm::from).collect::<Vec<Alarm>>())
        })
    }

    /// Ask the leader to hand the leadership to `member_id`. etcd accepts
    /// the request only on its leader, so the leader among the `connect`
    /// addresses is found first.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[None]",
        imports = ("typing"),
    ))]
    fn move_leader<'py>(&self, py: Python<'py>, member_id: i128) -> PyResult<Bound<'py, PyAny>> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        future_into_py(py, async move {
            core.move_leader(member_id).await?;
            // A bare `()` crosses the bridge as an empty tuple; the
            // caller is promised `None`.
            Ok::<Option<()>, CoreError>(None)
        })
    }
}

/// Maintenance operations of the synchronous client: the same methods as
/// [`AsyncMaintenance`], without `await`; the snapshot is an ordinary
/// iterator.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Maintenance {
    core: Arc<CoreClient>,
}

impl Maintenance {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Maintenance {
    /// The status of the member that answered.
    #[pyo3(signature = (*, endpoint = None))]
    fn status(&self, py: Python<'_>, endpoint: Option<&str>) -> PyResult<Status> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        block_on_detached(py, async move {
            core.status(endpoint.as_deref()).await.map(Status::from)
        })
    }

    /// Rebuild the database of the addressed member.
    #[pyo3(signature = (*, endpoint = None))]
    fn defragment(&self, py: Python<'_>, endpoint: Option<&str>) -> PyResult<()> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        block_on_detached(py, async move {
            core.defragment(endpoint.as_deref()).await?;
            Ok(())
        })
    }

    /// The snapshot of the addressed member's database as an iterator of
    /// chunks.
    #[pyo3(signature = (*, endpoint = None))]
    fn snapshot(&self, py: Python<'_>, endpoint: Option<&str>) -> PyResult<SnapshotStream> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        block_on_detached(py, async move {
            core.snapshot(endpoint.as_deref())
                .await
                .map(SnapshotStream::from_core)
        })
    }

    /// The hash of all keys up to `revision` inclusive.
    #[pyo3(signature = (revision, *, endpoint = None))]
    fn hash_kv(
        &self,
        py: Python<'_>,
        revision: i64,
        endpoint: Option<&str>,
    ) -> PyResult<HashKVResponse> {
        let core = self.core.clone();
        let endpoint = endpoint.map(str::to_string);
        block_on_detached(py, async move {
            core.hash_kv(revision, endpoint.as_deref())
                .await
                .map(HashKVResponse::from)
        })
    }

    /// The active alarms of the cluster.
    fn alarms(&self, py: Python<'_>) -> PyResult<Vec<Alarm>> {
        let core = self.core.clone();
        block_on_detached(py, async move {
            let alarms = core.alarms().await?;
            Ok(alarms.iter().map(Alarm::from).collect())
        })
    }

    /// Disarm `alarm`, or every active alarm one by one without one;
    /// returns the alarms etcd reported as disarmed.
    #[pyo3(signature = (*, alarm = None))]
    fn disarm_alarm(&self, py: Python<'_>, alarm: Option<&Alarm>) -> PyResult<Vec<Alarm>> {
        let core = self.core.clone();
        let alarm = alarm.map(|alarm| CoreAlarm {
            member_id: alarm.member_id,
            alarm: alarm.alarm.clone(),
        });
        block_on_detached(py, async move {
            let disarmed = core.disarm_alarm(alarm.as_ref()).await?;
            Ok(disarmed.iter().map(Alarm::from).collect())
        })
    }

    /// Ask the leader to hand the leadership to `member_id`.
    fn move_leader(&self, py: Python<'_>, member_id: i128) -> PyResult<()> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        block_on_detached(py, async move {
            core.move_leader(member_id).await?;
            Ok(())
        })
    }
}

/// One read of the snapshot slow path (`etcd3_rpy._snapshot`): the next
/// chunk, or `None` at the end — the Python frame raises
/// `StopAsyncIteration` there. Deliberately out of the stubs.
#[pyfunction]
fn _snapshot_next_chunk<'py>(
    py: Python<'py>,
    stream: &'py AsyncSnapshotStream,
) -> PyResult<Bound<'py, PyAny>> {
    let inner = stream.inner.clone();
    future_into_py(py, async move { inner.next_chunk().await })
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Status>()?;
    module.add_class::<HashKVResponse>()?;
    module.add_class::<Alarm>()?;
    module.add_class::<AsyncSnapshotStream>()?;
    module.add_class::<SnapshotStream>()?;
    module.add_class::<AsyncMaintenance>()?;
    module.add_class::<Maintenance>()?;
    module.add_function(wrap_pyfunction!(_snapshot_next_chunk, module)?)?;
    Ok(())
}
