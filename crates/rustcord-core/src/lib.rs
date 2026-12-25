pub mod flags;
pub mod http;
pub mod state;

pub use state::{ChannelData, GuildData, MemberData, MessageData, RoleData, StateStore, UserData};
pub use http::HttpClient;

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
