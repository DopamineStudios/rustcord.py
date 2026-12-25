use pyo3::prelude::*;
use rustcord_core::state::{GuildData, StateStore, UserData};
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

    fn get_username(&self, id: u64) -> Option<String> {
        self.inner.get_user(id).map(|u| u.username.clone())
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

    fn get_guild_name(&self, id: u64) -> Option<String> {
        self.inner.get_guild(id).map(|g| g.name.clone())
    }
}

impl PyStateStore {
    pub fn as_core(&self) -> Arc<StateStore> {
        self.inner.clone()
    }
}
