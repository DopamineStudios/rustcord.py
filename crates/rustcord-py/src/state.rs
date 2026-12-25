use pyo3::prelude::*;
use rustcord_core::state::{ChannelData, GuildData, MemberData, MessageData, RoleData, StateStore, UserData};
use std::sync::Arc;

#[pyclass(subclass, module = "rustcord._rustcord", name = "StateStore")]
#[derive(Clone)]
pub struct PyStateStore {
    inner: Arc<StateStore>,
}

#[pymethods]
impl PyStateStore {
    #[new]
    #[pyo3(signature = (max_messages = 1000))]
    fn new(max_messages: usize) -> Self {
        Self {
            inner: Arc::new(StateStore::new(max_messages)),
        }
    }

    fn clear(&self) {
        self.inner.clear();
    }

    fn add_user_raw(&self, id: u64, username: String, discriminator: String, bot: bool) {
        self.inner.add_user(UserData {
            id,
            username,
            discriminator,
            global_name: None,
            avatar: None,
            bot,
            system: false,
            public_flags: 0,
        });
    }

    fn add_guild_raw(&self, id: u64, name: String, owner_id: u64) {
        self.inner.add_guild(GuildData {
            id,
            name,
            owner_id,
            afk_channel_id: None,
            afk_timeout: 300,
            verification_level: 0,
            default_message_notifications: 0,
            explicit_content_filter: 0,
            mfa_level: 0,
            nsfw_level: 0,
        });
    }

    fn add_channel_raw(&self, id: u64, guild_id: Option<u64>, name: String, kind: u8) {
        self.inner.add_channel(ChannelData {
            id,
            guild_id,
            name,
            kind,
            position: 0,
            topic: None,
            nsfw: false,
            last_message_id: None,
            bitrate: None,
            user_limit: None,
        });
    }

    fn add_role_raw(&self, id: u64, guild_id: u64, name: String, colour: u32) {
        self.inner.add_role(RoleData {
            id,
            guild_id,
            name,
            colour,
            hoist: false,
            position: 0,
            permissions: 0,
            managed: false,
            mentionable: false,
        });
    }

    fn add_member_raw(&self, user_id: u64, guild_id: u64, nick: Option<String>) {
        self.inner.add_member(MemberData {
            user_id,
            guild_id,
            nick,
            roles: smallvec::SmallVec::new(),
            joined_at: None,
            premium_since: None,
            pending: false,
            flags: 0,
        });
    }

    fn add_message_raw(&self, id: u64, channel_id: u64, author_id: u64, content: String) {
        self.inner.add_message(MessageData {
            id,
            channel_id,
            guild_id: None,
            author_id,
            content,
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });
    }
}

impl PyStateStore {
    pub fn as_core(&self) -> Arc<StateStore> {
        self.inner.clone()
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "PyUser")]
pub struct PyUser {
    store: Py<PyStateStore>,
    id: u64,
}

#[pymethods]
impl PyUser {
    #[new]
    fn new(store: Py<PyStateStore>, id: u64) -> Self {
        Self { store, id }
    }

    #[getter]
    fn id(&self, _py: Python<'_>) -> u64 {
        self.id
    }

    #[getter]
    fn name(&self, py: Python<'_>) -> Option<String> {
        let store = self.store.borrow(py);
        store.inner.get_user(self.id).map(|u| u.username.clone())
    }

    fn __hash__(&self) -> u64 {
        self.id
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.id == other.id
    }

    fn __repr__(&self) -> String {
        format!("<PyUser id={}>", self.id)
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "PyGuild")]
pub struct PyGuild {
    store: Py<PyStateStore>,
    id: u64,
}

#[pymethods]
impl PyGuild {
    #[new]
    fn new(store: Py<PyStateStore>, id: u64) -> Self {
        Self { store, id }
    }

    #[getter]
    fn id(&self, _py: Python<'_>) -> u64 {
        self.id
    }

    #[getter]
    fn name(&self, py: Python<'_>) -> Option<String> {
        let store = self.store.borrow(py);
        store.inner.get_guild(self.id).map(|g| g.name.clone())
    }

    fn __hash__(&self) -> u64 {
        self.id
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.id == other.id
    }

    fn __repr__(&self) -> String {
        format!("<PyGuild id={}>", self.id)
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "PyChannel")]
pub struct PyChannel {
    store: Py<PyStateStore>,
    id: u64,
}

#[pymethods]
impl PyChannel {
    #[new]
    fn new(store: Py<PyStateStore>, id: u64) -> Self {
        Self { store, id }
    }

    #[getter]
    fn id(&self, _py: Python<'_>) -> u64 {
        self.id
    }

    #[getter]
    fn name(&self, py: Python<'_>) -> Option<String> {
        let store = self.store.borrow(py);
        store.inner.get_channel(self.id).map(|c| c.name.clone())
    }

    fn __hash__(&self) -> u64 {
        self.id
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.id == other.id
    }

    fn __repr__(&self) -> String {
        format!("<PyChannel id={}>", self.id)
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "PyRole")]
pub struct PyRole {
    store: Py<PyStateStore>,
    id: u64,
}

#[pymethods]
impl PyRole {
    #[new]
    fn new(store: Py<PyStateStore>, id: u64) -> Self {
        Self { store, id }
    }

    #[getter]
    fn id(&self, _py: Python<'_>) -> u64 {
        self.id
    }

    #[getter]
    fn name(&self, py: Python<'_>) -> Option<String> {
        let store = self.store.borrow(py);
        store.inner.get_role(self.id).map(|r| r.name.clone())
    }

    fn __hash__(&self) -> u64 {
        self.id
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.id == other.id
    }

    fn __repr__(&self) -> String {
        format!("<PyRole id={}>", self.id)
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "PyMember")]
pub struct PyMember {
    store: Py<PyStateStore>,
    guild_id: u64,
    user_id: u64,
}

#[pymethods]
impl PyMember {
    #[new]
    fn new(store: Py<PyStateStore>, guild_id: u64, user_id: u64) -> Self {
        Self { store, guild_id, user_id }
    }

    #[getter]
    fn guild_id(&self, _py: Python<'_>) -> u64 {
        self.guild_id
    }

    #[getter]
    fn user_id(&self, _py: Python<'_>) -> u64 {
        self.user_id
    }

    #[getter]
    fn nick(&self, py: Python<'_>) -> Option<String> {
        let store = self.store.borrow(py);
        store.inner.get_member(self.guild_id, self.user_id).and_then(|m| m.nick.clone())
    }

    fn __hash__(&self) -> u64 {
        self.guild_id ^ self.user_id
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.guild_id == other.guild_id && self.user_id == other.user_id
    }

    fn __repr__(&self) -> String {
        format!("<PyMember guild_id={} user_id={}>", self.guild_id, self.user_id)
    }
}

#[pyclass(subclass, module = "rustcord._rustcord", name = "PyMessage")]
pub struct PyMessage {
    store: Py<PyStateStore>,
    channel_id: u64,
    id: u64,
}

#[pymethods]
impl PyMessage {
    #[new]
    fn new(store: Py<PyStateStore>, channel_id: u64, id: u64) -> Self {
        Self { store, channel_id, id }
    }

    #[getter]
    fn id(&self, _py: Python<'_>) -> u64 {
        self.id
    }

    #[getter]
    fn content(&self, py: Python<'_>) -> Option<String> {
        let store = self.store.borrow(py);
        store.inner.get_messages(self.channel_id)
            .into_iter()
            .find(|m| m.id == self.id)
            .map(|m| m.content.clone())
    }

    fn __hash__(&self) -> u64 {
        self.id
    }

    fn __eq__(&self, other: &Self) -> bool {
        self.id == other.id
    }

    fn __repr__(&self) -> String {
        format!("<PyMessage id={}>", self.id)
    }
}
