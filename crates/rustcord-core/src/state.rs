use ahash::RandomState;
use dashmap::DashMap;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::VecDeque;
use std::sync::Arc;

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct UserData {
    pub id: u64,
    pub username: String,
    pub discriminator: String,
    pub global_name: Option<String>,
    pub avatar: Option<String>,
    pub bot: bool,
    pub system: bool,
    pub public_flags: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct RoleData {
    pub id: u64,
    pub guild_id: u64,
    pub name: String,
    pub colour: u32,
    pub hoist: bool,
    pub position: i32,
    pub permissions: u128,
    pub managed: bool,
    pub mentionable: bool,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MemberData {
    pub user_id: u64,
    pub guild_id: u64,
    pub nick: Option<String>,
    pub roles: SmallVec<[u64; 8]>,
    pub joined_at: Option<String>,
    pub premium_since: Option<String>,
    pub pending: bool,
    pub flags: u64,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ChannelData {
    pub id: u64,
    pub guild_id: Option<u64>,
    pub name: String,
    pub kind: u8,
    pub position: i32,
    pub topic: Option<String>,
    pub nsfw: bool,
    pub last_message_id: Option<u64>,
    pub bitrate: Option<u32>,
    pub user_limit: Option<u32>,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct GuildData {
    pub id: u64,
    pub name: String,
    pub owner_id: u64,
    pub afk_channel_id: Option<u64>,
    pub afk_timeout: u32,
    pub verification_level: u8,
    pub default_message_notifications: u8,
    pub explicit_content_filter: u8,
    pub mfa_level: u8,
    pub nsfw_level: u8,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct MessageData {
    pub id: u64,
    pub channel_id: u64,
    pub guild_id: Option<u64>,
    pub author_id: u64,
    pub content: String,
    pub timestamp: String,
    pub edited_timestamp: Option<String>,
    pub tts: bool,
    pub mention_everyone: bool,
}

/// Central state store acting as the single source of truth for cached Discord entities.
pub struct StateStore {
    pub users: DashMap<u64, Arc<UserData>, RandomState>,
    pub guilds: DashMap<u64, Arc<GuildData>, RandomState>,
    pub channels: DashMap<u64, Arc<ChannelData>, RandomState>,
    pub roles: DashMap<u64, Arc<RoleData>, RandomState>,
    pub members: DashMap<(u64, u64), Arc<MemberData>, RandomState>,
    pub messages: DashMap<u64, VecDeque<Arc<MessageData>>, RandomState>,
    pub messages_by_id: DashMap<u64, Arc<MessageData>, RandomState>,
    message_order: Mutex<VecDeque<(u64, u64)>>,
    pub max_messages: usize,
}

impl StateStore {
    pub fn new(max_messages: usize) -> Self {
        Self {
            users: DashMap::with_hasher(RandomState::default()),
            guilds: DashMap::with_hasher(RandomState::default()),
            channels: DashMap::with_hasher(RandomState::default()),
            roles: DashMap::with_hasher(RandomState::default()),
            members: DashMap::with_hasher(RandomState::default()),
            messages: DashMap::with_hasher(RandomState::default()),
            messages_by_id: DashMap::with_hasher(RandomState::default()),
            message_order: Mutex::new(VecDeque::with_capacity(max_messages)),
            max_messages,
        }
    }

    pub fn add_user(&self, user: UserData) {
        self.users.insert(user.id, Arc::new(user));
    }

    pub fn get_user(&self, id: u64) -> Option<Arc<UserData>> {
        self.users.get(&id).map(|r| r.value().clone())
    }

    pub fn remove_user(&self, id: u64) {
        self.users.remove(&id);
    }

    pub fn add_guild(&self, guild: GuildData) {
        self.guilds.insert(guild.id, Arc::new(guild));
    }

    pub fn get_guild(&self, id: u64) -> Option<Arc<GuildData>> {
        self.guilds.get(&id).map(|r| r.value().clone())
    }

    pub fn remove_guild(&self, guild_id: u64) {
        self.guilds.remove(&guild_id);
        self.members.retain(|&(gid, _), _| gid != guild_id);
        self.roles.retain(|_, r| r.guild_id != guild_id);

        let mut removed_channel_ids: Vec<u64> = Vec::new();
        self.channels.retain(|&cid, c| {
            if c.guild_id == Some(guild_id) {
                removed_channel_ids.push(cid);
                false
            } else {
                true
            }
        });

        for cid in removed_channel_ids {
            if let Some((_, msgs)) = self.messages.remove(&cid) {
                for m in msgs {
                    self.messages_by_id.remove(&m.id);
                }
            }
        }
    }

    pub fn add_channel(&self, channel: ChannelData) {
        self.channels.insert(channel.id, Arc::new(channel));
    }

    pub fn get_channel(&self, id: u64) -> Option<Arc<ChannelData>> {
        self.channels.get(&id).map(|r| r.value().clone())
    }

    pub fn remove_channel(&self, channel_id: u64) {
        self.channels.remove(&channel_id);
        if let Some((_, msgs)) = self.messages.remove(&channel_id) {
            for m in msgs {
                self.messages_by_id.remove(&m.id);
            }
        }
    }

    pub fn add_role(&self, role: RoleData) {
        self.roles.insert(role.id, Arc::new(role));
    }

    pub fn get_role(&self, id: u64) -> Option<Arc<RoleData>> {
        self.roles.get(&id).map(|r| r.value().clone())
    }

    pub fn remove_role(&self, role_id: u64) {
        self.roles.remove(&role_id);
    }

    pub fn add_member(&self, member: MemberData) {
        let key = (member.guild_id, member.user_id);
        self.members.insert(key, Arc::new(member));
    }

    pub fn get_member(&self, guild_id: u64, user_id: u64) -> Option<Arc<MemberData>> {
        self.members.get(&(guild_id, user_id)).map(|r| r.value().clone())
    }

    pub fn remove_member(&self, guild_id: u64, user_id: u64) {
        self.members.remove(&(guild_id, user_id));
    }

    pub fn add_message(&self, message: MessageData) {
        if self.max_messages == 0 {
            return;
        }
        let msg_id = message.id;
        let channel_id = message.channel_id;
        let arc_msg = Arc::new(message);

        // Update existing message in-place if already cached
        if self.messages_by_id.contains_key(&msg_id) {
            self.messages_by_id.insert(msg_id, arc_msg.clone());
            if let Some(mut queue) = self.messages.get_mut(&channel_id) {
                for existing in queue.iter_mut() {
                    if existing.id == msg_id {
                        *existing = arc_msg;
                        return;
                    }
                }
            }
            return;
        }

        let mut order = self.message_order.lock();
        while order.len() >= self.max_messages {
            if let Some((old_cid, old_mid)) = order.pop_front() {
                self.messages_by_id.remove(&old_mid);
                if let Some(mut queue) = self.messages.get_mut(&old_cid) {
                    queue.retain(|m| m.id != old_mid);
                    if queue.is_empty() {
                        drop(queue);
                        self.messages.remove(&old_cid);
                    }
                }
            }
        }
        order.push_back((channel_id, msg_id));
        drop(order);

        self.messages_by_id.insert(msg_id, arc_msg.clone());
        let mut queue = self.messages.entry(channel_id).or_insert_with(VecDeque::new);
        queue.push_back(arc_msg);
    }

    pub fn get_message(&self, message_id: u64) -> Option<Arc<MessageData>> {
        self.messages_by_id.get(&message_id).map(|r| r.value().clone())
    }

    pub fn get_messages(&self, channel_id: u64) -> Vec<Arc<MessageData>> {
        if let Some(queue) = self.messages.get(&channel_id) {
            queue.iter().cloned().collect()
        } else {
            Vec::new()
        }
    }

    pub fn remove_message(&self, channel_id: u64, message_id: u64) {
        self.messages_by_id.remove(&message_id);
        if let Some(mut queue) = self.messages.get_mut(&channel_id) {
            queue.retain(|m| m.id != message_id);
            if queue.is_empty() {
                drop(queue);
                self.messages.remove(&channel_id);
            }
        }
    }

    pub fn clear(&self) {
        self.users.clear();
        self.guilds.clear();
        self.channels.clear();
        self.roles.clear();
        self.members.clear();
        self.messages.clear();
        self.messages_by_id.clear();
        self.message_order.lock().clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_state_store_operations() {
        let store = StateStore::new(2);
        store.add_user(UserData {
            id: 123,
            username: "testuser".into(),
            discriminator: "0001".into(),
            global_name: None,
            avatar: None,
            bot: false,
            system: false,
            public_flags: 0,
        });

        assert!(store.get_user(123).is_some());
        assert_eq!(store.get_user(123).unwrap().username, "testuser");

        store.add_message(MessageData {
            id: 1,
            channel_id: 456,
            guild_id: Some(789),
            author_id: 123,
            content: "hello".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });
        store.add_message(MessageData {
            id: 2,
            channel_id: 456,
            guild_id: Some(789),
            author_id: 123,
            content: "world".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });
        store.add_message(MessageData {
            id: 3,
            channel_id: 999,
            guild_id: Some(789),
            author_id: 123,
            content: "overflow".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });

        // Global cap of 2 across all channels
        assert_eq!(store.messages_by_id.len(), 2);
        assert!(store.get_message(1).is_none());
        assert!(store.get_message(2).is_some());
        assert!(store.get_message(3).is_some());

        // Cascading guild removal cleans up channels AND messages
        store.add_guild(GuildData {
            id: 789,
            name: "Guild".into(),
            owner_id: 123,
            afk_channel_id: None,
            afk_timeout: 300,
            verification_level: 0,
            default_message_notifications: 0,
            explicit_content_filter: 0,
            mfa_level: 0,
            nsfw_level: 0,
        });
        store.add_channel(ChannelData {
            id: 456,
            guild_id: Some(789),
            name: "general".into(),
            kind: 0,
            position: 0,
            topic: None,
            nsfw: false,
            last_message_id: None,
            bitrate: None,
            user_limit: None,
        });
        store.remove_guild(789);
        assert!(store.get_channel(456).is_none());
        assert!(store.get_message(2).is_none());

        store.remove_user(123);
        assert!(store.get_user(123).is_none());
    }
}
