//! The cluster sub-API of both clients: the members of the etcd cluster
//! and the operations that change the membership.

use std::sync::Arc;

use etcd3_rpy_core::client::Client as CoreClient;
use etcd3_rpy_core::model::Member as CoreMember;
use pyo3::prelude::*;
use pyo3_stub_gen::derive::{gen_stub_pyclass, gen_stub_pymethods};

use crate::bridge::future_into_py;
use crate::convert::member_id_of;
use crate::runtime::block_on_detached;

/// One member of the etcd cluster: an identifier assigned by etcd, the
/// name, the peer URLs of the raft channel, the client URLs and the
/// learner flag. A member registered but not started yet has an empty
/// name and no client URLs.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Member {
    #[pyo3(get)]
    id: u64,
    #[pyo3(get)]
    name: String,
    #[pyo3(get)]
    peer_urls: Vec<String>,
    #[pyo3(get)]
    client_urls: Vec<String>,
    #[pyo3(get)]
    is_learner: bool,
}

impl From<&CoreMember> for Member {
    fn from(member: &CoreMember) -> Self {
        Self {
            id: member.id,
            name: member.name.clone(),
            peer_urls: member.peer_urls.clone(),
            client_urls: member.client_urls.clone(),
            is_learner: member.is_learner,
        }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Member {
    fn __eq__(&self, other: &Bound<'_, PyAny>) -> bool {
        match other.extract::<pyo3::PyRef<'_, Member>>() {
            Ok(other) => {
                self.id == other.id
                    && self.name == other.name
                    && self.peer_urls == other.peer_urls
                    && self.client_urls == other.client_urls
                    && self.is_learner == other.is_learner
            }
            Err(_) => false,
        }
    }

    fn __repr__(&self) -> String {
        format!(
            "Member(id={}, name={:?}, peer_urls={:?}, client_urls={:?}, is_learner={})",
            self.id, self.name, self.peer_urls, self.client_urls, self.is_learner
        )
    }
}

/// Cluster operations of the async client.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct AsyncCluster {
    core: Arc<CoreClient>,
}

impl AsyncCluster {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl AsyncCluster {
    /// The members of the cluster as the answering member knows them: a
    /// member registered but not started yet has an empty name and no
    /// client URLs.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[Member]]",
        imports = ("typing"),
    ))]
    fn member_list<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        future_into_py(py, async move {
            let members = core.member_list().await?;
            Ok(members.iter().map(Member::from).collect::<Vec<Member>>())
        })
    }

    /// Register a new member with the given peer URLs and return it: an
    /// identifier assigned by etcd, an empty name and no client URLs —
    /// start its etcd process against those URLs afterwards. With
    /// `learner` the member joins without a vote, outside the quorum; a
    /// learner must be promoted once it has caught up with the leader.
    #[pyo3(signature = (peer_urls, *, learner = false))]
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[Member]",
        imports = ("typing"),
    ))]
    fn member_add<'py>(
        &self,
        py: Python<'py>,
        peer_urls: Vec<String>,
        learner: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let core = self.core.clone();
        future_into_py(py, async move {
            let member = core.member_add(&peer_urls, learner).await?;
            Ok(Member::from(&member))
        })
    }

    /// Remove a member; its process exits on its own. Returns the members
    /// that remain. A change that would leave the cluster without a
    /// quorum is refused with `EtcdUnavailable`.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[Member]]",
        imports = ("typing"),
    ))]
    fn member_remove<'py>(&self, py: Python<'py>, member_id: i128) -> PyResult<Bound<'py, PyAny>> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        future_into_py(py, async move {
            let members = core.member_remove(member_id).await?;
            Ok(members.iter().map(Member::from).collect::<Vec<Member>>())
        })
    }

    /// Replace the peer URLs of a member, which keeps running; restart
    /// its process with the new URLs to serve them. Returns the members
    /// after the change.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[Member]]",
        imports = ("typing"),
    ))]
    fn member_update<'py>(
        &self,
        py: Python<'py>,
        member_id: i128,
        peer_urls: Vec<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        future_into_py(py, async move {
            let members = core.member_update(member_id, &peer_urls).await?;
            Ok(members.iter().map(Member::from).collect::<Vec<Member>>())
        })
    }

    /// Turn a learner that has started and caught up with the leader into
    /// a voting member; returns the members after the change.
    #[gen_stub(override_return_type(
        type_repr = "typing.Awaitable[list[Member]]",
        imports = ("typing"),
    ))]
    fn member_promote<'py>(&self, py: Python<'py>, member_id: i128) -> PyResult<Bound<'py, PyAny>> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        future_into_py(py, async move {
            let members = core.member_promote(member_id).await?;
            Ok(members.iter().map(Member::from).collect::<Vec<Member>>())
        })
    }
}

/// Cluster operations of the synchronous client: the same methods as
/// [`AsyncCluster`], without `await`.
#[gen_stub_pyclass]
#[pyclass]
#[derive(Clone)]
pub(crate) struct Cluster {
    core: Arc<CoreClient>,
}

impl Cluster {
    pub(crate) fn new(core: Arc<CoreClient>) -> Self {
        Self { core }
    }
}

#[gen_stub_pymethods]
#[pymethods]
impl Cluster {
    /// The members of the cluster as the answering member knows them.
    fn member_list(&self, py: Python<'_>) -> PyResult<Vec<Member>> {
        let core = self.core.clone();
        block_on_detached(py, async move {
            let members = core.member_list().await?;
            Ok(members.iter().map(Member::from).collect())
        })
    }

    /// Register a new member with the given peer URLs and return it.
    #[pyo3(signature = (peer_urls, *, learner = false))]
    fn member_add(
        &self,
        py: Python<'_>,
        peer_urls: Vec<String>,
        learner: bool,
    ) -> PyResult<Member> {
        let core = self.core.clone();
        block_on_detached(py, async move {
            let member = core.member_add(&peer_urls, learner).await?;
            Ok(Member::from(&member))
        })
    }

    /// Remove a member; returns the members that remain.
    fn member_remove(&self, py: Python<'_>, member_id: i128) -> PyResult<Vec<Member>> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        block_on_detached(py, async move {
            let members = core.member_remove(member_id).await?;
            Ok(members.iter().map(Member::from).collect())
        })
    }

    /// Replace the peer URLs of a member; returns the members after the
    /// change.
    fn member_update(
        &self,
        py: Python<'_>,
        member_id: i128,
        peer_urls: Vec<String>,
    ) -> PyResult<Vec<Member>> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        block_on_detached(py, async move {
            let members = core.member_update(member_id, &peer_urls).await?;
            Ok(members.iter().map(Member::from).collect())
        })
    }

    /// Turn a learner into a voting member; returns the members after the
    /// change.
    fn member_promote(&self, py: Python<'_>, member_id: i128) -> PyResult<Vec<Member>> {
        let member_id = member_id_of(member_id)?;
        let core = self.core.clone();
        block_on_detached(py, async move {
            let members = core.member_promote(member_id).await?;
            Ok(members.iter().map(Member::from).collect())
        })
    }
}

/// Register the module's classes.
pub(crate) fn register(module: &Bound<'_, PyModule>) -> PyResult<()> {
    module.add_class::<Member>()?;
    module.add_class::<AsyncCluster>()?;
    module.add_class::<Cluster>()?;
    Ok(())
}
