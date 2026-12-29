use pyo3::prelude::*;
use rustcord_core::state::{
    ChannelData, GuildData, MemberData, MessageData, RoleData, StateStore, UserData,
};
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

    fn clear(&self, py: Python<'_>) {
        py.detach(|| self.inner.clear());
    }

    #[pyo3(signature = (id, username, discriminator, bot, global_name = None, avatar = None, system = false, public_flags = 0))]
    fn add_user_raw(
        &self,
        id: u64,
        username: String,
        discriminator: String,
        bot: bool,
        global_name: Option<String>,
        avatar: Option<String>,
        system: bool,
        public_flags: u64,
    ) {
        self.inner.add_user(UserData {
            id,
            username,
            discriminator,
            global_name,
            avatar,
            bot,
            system,
            public_flags,
        });
    }

    fn remove_user(&self, id: u64) {
        self.inner.remove_user(id);
    }

    fn get_user(slf: &Bound<'_, Self>, id: u64) -> Option<PyUser> {
        slf.borrow().inner.get_user(id).map(|_| PyUser {
            store: slf.clone().unbind(),
            id,
        })
    }

    #[pyo3(signature = (id, name, owner_id, afk_channel_id = None, afk_timeout = 300, verification_level = 0, default_message_notifications = 0, explicit_content_filter = 0, mfa_level = 0, nsfw_level = 0))]
    fn add_guild_raw(
        &self,
        id: u64,
        name: String,
        owner_id: u64,
        afk_channel_id: Option<u64>,
        afk_timeout: u32,
        verification_level: u8,
        default_message_notifications: u8,
        explicit_content_filter: u8,
        mfa_level: u8,
        nsfw_level: u8,
    ) {
        self.inner.add_guild(GuildData {
            id,
            name,
            owner_id,
            afk_channel_id,
            afk_timeout,
            verification_level,
            default_message_notifications,
            explicit_content_filter,
            mfa_level,
            nsfw_level,
        });
    }

    fn remove_guild(&self, py: Python<'_>, guild_id: u64) {
        py.detach(|| self.inner.remove_guild(guild_id));
    }

    fn get_guild(slf: &Bound<'_, Self>, id: u64) -> Option<PyGuild> {
        slf.borrow().inner.get_guild(id).map(|_| PyGuild {
            store: slf.clone().unbind(),
            id,
        })
    }

    #[pyo3(signature = (id, guild_id, name, kind, position = 0, topic = None, nsfw = false, last_message_id = None, bitrate = None, user_limit = None))]
    fn add_channel_raw(
        &self,
        id: u64,
        guild_id: Option<u64>,
        name: String,
        kind: u8,
        position: i32,
        topic: Option<String>,
        nsfw: bool,
        last_message_id: Option<u64>,
        bitrate: Option<u32>,
        user_limit: Option<u32>,
    ) {
        self.inner.add_channel(ChannelData {
            id,
            guild_id,
            name,
            kind,
            position,
            topic,
            nsfw,
            last_message_id,
            bitrate,
            user_limit,
        });
    }

    fn remove_channel(&self, channel_id: u64) {
        self.inner.remove_channel(channel_id);
    }

    fn get_channel(slf: &Bound<'_, Self>, id: u64) -> Option<PyChannel> {
        slf.borrow().inner.get_channel(id).map(|_| PyChannel {
            store: slf.clone().unbind(),
            id,
        })
    }

    #[pyo3(signature = (id, guild_id, name, colour, hoist = false, position = 0, permissions = 0, managed = false, mentionable = false))]
    fn add_role_raw(
        &self,
        id: u64,
        guild_id: u64,
        name: String,
        colour: u32,
        hoist: bool,
        position: i32,
        permissions: u128,
        managed: bool,
        mentionable: bool,
    ) {
        self.inner.add_role(RoleData {
            id,
            guild_id,
            name,
            colour,
            hoist,
            position,
            permissions,
            managed,
            mentionable,
        });
    }

    fn remove_role(&self, role_id: u64) {
        self.inner.remove_role(role_id);
    }

    fn get_role(slf: &Bound<'_, Self>, id: u64) -> Option<PyRole> {
        slf.borrow().inner.get_role(id).map(|_| PyRole {
            store: slf.clone().unbind(),
            id,
        })
    }

    #[pyo3(signature = (user_id, guild_id, nick = None, roles = None, joined_at = None, premium_since = None, pending = false, flags = 0))]
    fn add_member_raw(
        &self,
        user_id: u64,
        guild_id: u64,
        nick: Option<String>,
        roles: Option<Vec<u64>>,
        joined_at: Option<String>,
        premium_since: Option<String>,
        pending: bool,
        flags: u64,
    ) {
        self.inner.add_member(MemberData {
            user_id,
            guild_id,
            nick,
            roles: roles.map(smallvec::SmallVec::from_vec).unwrap_or_default(),
            joined_at,
            premium_since,
            pending,
            flags,
        });
    }

    fn remove_member(&self, guild_id: u64, user_id: u64) {
        self.inner.remove_member(guild_id, user_id);
    }

    fn get_member(slf: &Bound<'_, Self>, guild_id: u64, user_id: u64) -> Option<PyMember> {
        slf.borrow()
            .inner
            .get_member(guild_id, user_id)
            .map(|_| PyMember {
                store: slf.clone().unbind(),
                guild_id,
                user_id,
            })
    }

    #[pyo3(signature = (id, channel_id, author_id, content, guild_id = None, timestamp = None, edited_timestamp = None, tts = false, mention_everyone = false))]
    fn add_message_raw(
        &self,
        id: u64,
        channel_id: u64,
        author_id: u64,
        content: String,
        guild_id: Option<u64>,
        timestamp: Option<String>,
        edited_timestamp: Option<String>,
        tts: bool,
        mention_everyone: bool,
    ) {
        self.inner.add_message(MessageData {
            id,
            channel_id,
            guild_id,
            author_id,
            content,
            timestamp: timestamp.unwrap_or_else(|| "now".into()),
            edited_timestamp,
            tts,
            mention_everyone,
        });
    }

    fn remove_message(&self, channel_id: u64, message_id: u64) {
        self.inner.remove_message(channel_id, message_id);
    }

    fn get_message(slf: &Bound<'_, Self>, message_id: u64) -> Option<PyMessage> {
        slf.borrow().inner.get_message(message_id).map(|m| PyMessage {
            store: slf.clone().unbind(),
            channel_id: m.channel_id,
            id: m.id,
        })
    }

    fn user_count(&self) -> usize {
        self.inner.users.len()
    }

    fn guild_count(&self) -> usize {
        self.inner.guilds.len()
    }

    fn channel_count(&self) -> usize {
        self.inner.channels.len()
    }

    fn role_count(&self) -> usize {
        self.inner.roles.len()
    }

    fn member_count(&self) -> usize {
        self.inner.members.len()
    }

    fn message_count(&self) -> usize {
        self.inner.messages_by_id.len()
    }

    fn message_order_count(&self) -> usize {
        self.inner.message_order_len()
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
        self.id >> 22
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(other_user) = other.cast::<PyUser>() {
            return Ok((self.id == other_user.borrow().id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        if let Ok(other_member) = other.cast::<PyMember>() {
            return Ok((self.id == other_member.borrow().user_id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        Ok(py.NotImplemented())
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
        self.id >> 22
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(other_guild) = other.cast::<PyGuild>() {
            return Ok((self.id == other_guild.borrow().id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        Ok(py.NotImplemented())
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
        self.id >> 22
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(other_channel) = other.cast::<PyChannel>() {
            return Ok((self.id == other_channel.borrow().id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        Ok(py.NotImplemented())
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
        self.id >> 22
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(other_role) = other.cast::<PyRole>() {
            return Ok((self.id == other_role.borrow().id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        Ok(py.NotImplemented())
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
        Self {
            store,
            guild_id,
            user_id,
        }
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
        store
            .inner
            .get_member(self.guild_id, self.user_id)
            .and_then(|m| m.nick.clone())
    }

    fn __hash__(&self) -> u64 {
        self.user_id >> 22
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(other_member) = other.cast::<PyMember>() {
            return Ok((self.user_id == other_member.borrow().user_id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        if let Ok(other_user) = other.cast::<PyUser>() {
            return Ok((self.user_id == other_user.borrow().id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        Ok(py.NotImplemented())
    }

    fn __repr__(&self) -> String {
        format!(
            "<PyMember guild_id={} user_id={}>",
            self.guild_id, self.user_id
        )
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
        Self {
            store,
            channel_id,
            id,
        }
    }

    #[getter]
    fn id(&self, _py: Python<'_>) -> u64 {
        self.id
    }

    #[getter]
    fn channel_id(&self, _py: Python<'_>) -> u64 {
        self.channel_id
    }

    #[getter]
    fn content(&self, py: Python<'_>) -> Option<String> {
        let store = self.store.borrow(py);
        store.inner.get_message(self.id).map(|m| m.content.clone())
    }

    fn __hash__(&self) -> u64 {
        self.id >> 22
    }

    fn __eq__(&self, py: Python<'_>, other: &Bound<'_, PyAny>) -> PyResult<Py<PyAny>> {
        if let Ok(other_msg) = other.cast::<PyMessage>() {
            return Ok((self.id == other_msg.borrow().id)
                .into_pyobject(py)?
                .to_owned()
                .into_any()
                .unbind());
        }
        Ok(py.NotImplemented())
    }

    fn __repr__(&self) -> String {
        format!("<PyMessage id={}>", self.id)
    }
}
