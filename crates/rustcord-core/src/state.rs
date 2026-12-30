use ahash::RandomState;
use dashmap::DashMap;
use parking_lot::Mutex;
use smallvec::SmallVec;
use std::collections::{HashSet, VecDeque};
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
    guild_channels: DashMap<u64, HashSet<u64, RandomState>, RandomState>,
    guild_roles: DashMap<u64, HashSet<u64, RandomState>, RandomState>,
    guild_members: DashMap<u64, HashSet<u64, RandomState>, RandomState>,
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
            guild_channels: DashMap::with_hasher(RandomState::default()),
            guild_roles: DashMap::with_hasher(RandomState::default()),
            guild_members: DashMap::with_hasher(RandomState::default()),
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

    pub fn remove_guild(&self, guild_id: u64) -> (Vec<u64>, Vec<u64>, Vec<u64>, Vec<u64>) {
        self.guilds.remove(&guild_id);

        let removed_members: Vec<u64> = self
            .guild_members
            .remove(&guild_id)
            .map(|(_, set)| {
                let ids: Vec<u64> = set.into_iter().collect();
                for &uid in &ids {
                    self.members.remove(&(guild_id, uid));
                }
                ids
            })
            .unwrap_or_default();

        let removed_roles: Vec<u64> = self
            .guild_roles
            .remove(&guild_id)
            .map(|(_, set)| {
                let ids: Vec<u64> = set.into_iter().collect();
                for &rid in &ids {
                    self.roles.remove(&rid);
                }
                ids
            })
            .unwrap_or_default();

        let mut removed_channels: Vec<u64> = Vec::new();
        let mut removed_messages: Vec<u64> = Vec::new();
        let mut removed_message_set: HashSet<u64, RandomState> =
            HashSet::with_hasher(RandomState::default());

        if let Some((_, channel_ids)) = self.guild_channels.remove(&guild_id) {
            removed_channels.reserve(channel_ids.len());
            for cid in channel_ids {
                removed_channels.push(cid);
                self.channels.remove(&cid);
                if let Some((_, msgs)) = self.messages.remove(&cid) {
                    for m in msgs {
                        self.messages_by_id.remove(&m.id);
                        removed_message_set.insert(m.id);
                        removed_messages.push(m.id);
                    }
                }
            }
        }

        // Evict any remaining thread or unindexed guild messages
        let extra_orphans: Vec<(u64, u64)> = self
            .messages_by_id
            .iter()
            .filter_map(|r| {
                let msg = r.value();
                if msg.guild_id == Some(guild_id) && !removed_message_set.contains(&msg.id) {
                    Some((msg.channel_id, msg.id))
                } else {
                    None
                }
            })
            .collect();

        for (cid, mid) in extra_orphans {
            self.messages_by_id.remove(&mid);
            if let Some(mut queue) = self.messages.get_mut(&cid) {
                queue.retain(|m| m.id != mid);
                if queue.is_empty() {
                    drop(queue);
                    self.messages.remove(&cid);
                }
            }
            removed_message_set.insert(mid);
            removed_messages.push(mid);
        }

        if !removed_message_set.is_empty() {
            self.message_order
                .lock()
                .retain(|&(_, mid)| !removed_message_set.contains(&mid));
        }

        (
            removed_channels,
            removed_roles,
            removed_members,
            removed_messages,
        )
    }

    pub fn guild_channel_ids(&self, guild_id: u64) -> Vec<u64> {
        self.guild_channels
            .get(&guild_id)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn guild_role_ids(&self, guild_id: u64) -> Vec<u64> {
        self.guild_roles
            .get(&guild_id)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn guild_member_ids(&self, guild_id: u64) -> Vec<u64> {
        self.guild_members
            .get(&guild_id)
            .map(|s| s.iter().copied().collect())
            .unwrap_or_default()
    }

    pub fn guild_member_count(&self, guild_id: u64) -> usize {
        self.guild_members
            .get(&guild_id)
            .map(|s| s.len())
            .unwrap_or(0)
    }

    pub fn guild_channel_count(&self, guild_id: u64) -> usize {
        self.guild_channels
            .get(&guild_id)
            .map(|s| s.len())
            .unwrap_or(0)
    }

    pub fn guild_role_count(&self, guild_id: u64) -> usize {
        self.guild_roles
            .get(&guild_id)
            .map(|s| s.len())
            .unwrap_or(0)
    }

    pub fn message_ids_in_order(&self) -> Vec<u64> {
        self.message_order
            .lock()
            .iter()
            .map(|&(_, mid)| mid)
            .collect()
    }

    pub fn message_ids_reversed(&self) -> Vec<u64> {
        self.message_order
            .lock()
            .iter()
            .rev()
            .map(|&(_, mid)| mid)
            .collect()
    }

    pub fn add_channel(&self, channel: ChannelData) {
        let cid = channel.id;
        let new_gid = channel.guild_id;
        if let Some(prev) = self.channels.insert(cid, Arc::new(channel)) {
            if prev.guild_id != new_gid {
                if let Some(old_gid) = prev.guild_id {
                    self.remove_from_index(&self.guild_channels, old_gid, cid);
                }
            }
        }
        if let Some(gid) = new_gid {
            self.guild_channels
                .entry(gid)
                .or_insert_with(|| HashSet::with_hasher(RandomState::default()))
                .insert(cid);
        }
    }

    pub fn get_channel(&self, id: u64) -> Option<Arc<ChannelData>> {
        self.channels.get(&id).map(|r| r.value().clone())
    }

    pub fn remove_channel(&self, channel_id: u64) -> Vec<u64> {
        if let Some((_, channel)) = self.channels.remove(&channel_id) {
            if let Some(gid) = channel.guild_id {
                self.remove_from_index(&self.guild_channels, gid, channel_id);
            }
        }
        let mut removed_messages = Vec::new();
        if let Some((_, msgs)) = self.messages.remove(&channel_id) {
            let mut removed_ids: HashSet<u64, RandomState> =
                HashSet::with_capacity_and_hasher(msgs.len(), RandomState::default());
            for m in msgs {
                self.messages_by_id.remove(&m.id);
                removed_ids.insert(m.id);
                removed_messages.push(m.id);
            }
            if !removed_ids.is_empty() {
                self.message_order
                    .lock()
                    .retain(|&(_, mid)| !removed_ids.contains(&mid));
            }
        }
        removed_messages
    }

    pub fn add_role(&self, role: RoleData) {
        let rid = role.id;
        let new_gid = role.guild_id;
        if let Some(prev) = self.roles.insert(rid, Arc::new(role)) {
            if prev.guild_id != new_gid {
                self.remove_from_index(&self.guild_roles, prev.guild_id, rid);
            }
        }
        self.guild_roles
            .entry(new_gid)
            .or_insert_with(|| HashSet::with_hasher(RandomState::default()))
            .insert(rid);
    }

    pub fn get_role(&self, id: u64) -> Option<Arc<RoleData>> {
        self.roles.get(&id).map(|r| r.value().clone())
    }

    pub fn remove_role(&self, role_id: u64) {
        if let Some((_, role)) = self.roles.remove(&role_id) {
            self.remove_from_index(&self.guild_roles, role.guild_id, role_id);
        }
    }

    pub fn add_member(&self, member: MemberData) {
        let gid = member.guild_id;
        let uid = member.user_id;
        self.members.insert((gid, uid), Arc::new(member));
        self.guild_members
            .entry(gid)
            .or_insert_with(|| HashSet::with_hasher(RandomState::default()))
            .insert(uid);
    }

    pub fn get_member(&self, guild_id: u64, user_id: u64) -> Option<Arc<MemberData>> {
        self.members
            .get(&(guild_id, user_id))
            .map(|r| r.value().clone())
    }

    pub fn remove_member(&self, guild_id: u64, user_id: u64) {
        if self.members.remove(&(guild_id, user_id)).is_some() {
            self.remove_from_index(&self.guild_members, guild_id, user_id);
        }
    }

    fn remove_from_index(
        &self,
        index: &DashMap<u64, HashSet<u64, RandomState>, RandomState>,
        guild_id: u64,
        entity_id: u64,
    ) {
        if let Some(mut set) = index.get_mut(&guild_id) {
            set.remove(&entity_id);
            if set.is_empty() {
                drop(set);
                index.remove(&guild_id);
            }
        }
    }

    pub fn add_message(&self, message: MessageData) -> Vec<u64> {
        if self.max_messages == 0 {
            return Vec::new();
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
                        return Vec::new();
                    }
                }
            }
            return Vec::new();
        }

        let mut evicted = Vec::new();
        let mut order = self.message_order.lock();
        while order.len() >= self.max_messages {
            if let Some((old_cid, old_mid)) = order.pop_front() {
                self.messages_by_id.remove(&old_mid);
                evicted.push(old_mid);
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
        evicted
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
        let removed = self.messages_by_id.remove(&message_id).is_some();
        if let Some(mut queue) = self.messages.get_mut(&channel_id) {
            queue.retain(|m| m.id != message_id);
            if queue.is_empty() {
                drop(queue);
                self.messages.remove(&channel_id);
            }
        }
        if removed {
            self.message_order
                .lock()
                .retain(|&(_, mid)| mid != message_id);
        }
    }

    pub fn message_order_len(&self) -> usize {
        self.message_order.lock().len()
    }

    pub fn clear(&self) {
        self.users.clear();
        self.guilds.clear();
        self.channels.clear();
        self.roles.clear();
        self.members.clear();
        self.messages.clear();
        self.messages_by_id.clear();
        self.guild_channels.clear();
        self.guild_roles.clear();
        self.guild_members.clear();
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
            guild_id: Some(790),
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

        // Cascading guild removal cleans up channels, roles, members, messages, AND message_order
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
        store.add_role(RoleData {
            id: 500,
            guild_id: 789,
            name: "Admin".into(),
            colour: 0xFF0000,
            hoist: false,
            position: 1,
            permissions: 8,
            managed: false,
            mentionable: false,
        });
        store.add_member(MemberData {
            user_id: 123,
            guild_id: 789,
            nick: Some("Nick".into()),
            roles: SmallVec::new(),
            joined_at: None,
            premium_since: None,
            pending: false,
            flags: 0,
        });
        // Add an unrelated guild that must survive removal of guild 789
        store.add_guild(GuildData {
            id: 790,
            name: "Other Guild".into(),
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
            id: 999,
            guild_id: Some(790),
            name: "other".into(),
            kind: 0,
            position: 0,
            topic: None,
            nsfw: false,
            last_message_id: None,
            bitrate: None,
            user_limit: None,
        });
        store.remove_guild(789);
        assert!(store.get_guild(789).is_none());
        assert!(store.get_channel(456).is_none());
        assert!(store.get_role(500).is_none());
        assert!(store.get_member(789, 123).is_none());
        assert!(store.get_message(2).is_none());
        assert_eq!(store.messages_by_id.len(), 1);
        assert_eq!(store.message_order_len(), 1);
        assert!(store.get_guild(790).is_some());
        assert!(store.get_channel(999).is_some());
        assert!(store.get_message(3).is_some());

        store.remove_message(999, 3);
        assert_eq!(store.messages_by_id.len(), 0);
        assert_eq!(store.message_order_len(), 0);

        store.remove_user(123);
        assert!(store.get_user(123).is_none());
    }

    #[test]
    fn test_zero_max_messages_and_in_place_update() {
        let zero_store = StateStore::new(0);
        zero_store.add_message(MessageData {
            id: 1,
            channel_id: 10,
            guild_id: None,
            author_id: 1,
            content: "ignored".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });
        assert_eq!(zero_store.messages_by_id.len(), 0);
        assert_eq!(zero_store.message_order_len(), 0);

        let store = StateStore::new(5);
        store.add_message(MessageData {
            id: 10,
            channel_id: 20,
            guild_id: None,
            author_id: 1,
            content: "original".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });
        store.add_message(MessageData {
            id: 10,
            channel_id: 20,
            guild_id: None,
            author_id: 1,
            content: "edited".into(),
            timestamp: "now".into(),
            edited_timestamp: Some("later".into()),
            tts: false,
            mention_everyone: false,
        });
        assert_eq!(store.messages_by_id.len(), 1);
        assert_eq!(store.message_order_len(), 1);
        assert_eq!(store.get_message(10).unwrap().content, "edited");
    }

    #[test]
    fn test_remove_channel_prunes_message_order() {
        let store = StateStore::new(5);
        store.add_channel(ChannelData {
            id: 10,
            guild_id: None,
            name: "dm".into(),
            kind: 1,
            position: 0,
            topic: None,
            nsfw: false,
            last_message_id: None,
            bitrate: None,
            user_limit: None,
        });
        store.add_message(MessageData {
            id: 1,
            channel_id: 10,
            guild_id: None,
            author_id: 1,
            content: "a".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });
        store.add_message(MessageData {
            id: 2,
            channel_id: 20,
            guild_id: None,
            author_id: 1,
            content: "b".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });
        store.remove_channel(10);
        assert_eq!(store.messages_by_id.len(), 1);
        assert_eq!(store.message_order_len(), 1);
        assert!(store.get_message(2).is_some());
    }

    #[test]
    fn test_remove_guild_evicts_thread_and_unindexed_messages() {
        let store = StateStore::new(10);
        store.add_guild(GuildData {
            id: 100,
            name: "Guild 100".into(),
            owner_id: 1,
            afk_channel_id: None,
            afk_timeout: 300,
            verification_level: 0,
            default_message_notifications: 0,
            explicit_content_filter: 0,
            mfa_level: 0,
            nsfw_level: 0,
        });
        store.add_channel(ChannelData {
            id: 101,
            guild_id: Some(100),
            name: "indexed-channel".into(),
            kind: 0,
            position: 0,
            topic: None,
            nsfw: false,
            last_message_id: None,
            bitrate: None,
            user_limit: None,
        });

        // Message in indexed guild channel
        store.add_message(MessageData {
            id: 1001,
            channel_id: 101,
            guild_id: Some(100),
            author_id: 1,
            content: "indexed message".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });

        // Message in thread channel (not indexed in guild_channels)
        store.add_message(MessageData {
            id: 1002,
            channel_id: 999,
            guild_id: Some(100),
            author_id: 1,
            content: "thread message".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });

        // Message in another guild
        store.add_message(MessageData {
            id: 2001,
            channel_id: 201,
            guild_id: Some(200),
            author_id: 2,
            content: "other guild message".into(),
            timestamp: "now".into(),
            edited_timestamp: None,
            tts: false,
            mention_everyone: false,
        });

        assert_eq!(store.messages_by_id.len(), 3);
        assert_eq!(store.message_order_len(), 3);

        let (removed_channels, _, _, removed_messages) = store.remove_guild(100);
        assert_eq!(removed_channels, vec![101]);
        assert!(removed_messages.contains(&1001));
        assert!(removed_messages.contains(&1002));
        assert_eq!(removed_messages.len(), 2);

        assert!(store.get_message(1001).is_none());
        assert!(store.get_message(1002).is_none());
        assert!(store.get_message(2001).is_some());
        assert_eq!(store.messages_by_id.len(), 1);
        assert_eq!(store.message_order_len(), 1);
        assert_eq!(store.get_messages(999).len(), 0);
        assert_eq!(store.get_messages(101).len(), 0);
    }
}
