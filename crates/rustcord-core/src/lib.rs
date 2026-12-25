pub mod flags;
pub mod state;

pub use state::{StateStore, UserData, GuildData, ChannelData, RoleData, MemberData, MessageData};

pub fn core_version() -> &'static str {
    "0.1.0"
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_core_version() {
        assert_eq!(core_version(), "0.1.0");
    }
}
