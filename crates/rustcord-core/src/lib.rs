pub mod flags;
pub mod gateway;
pub mod http;
pub mod shard;
pub mod state;
pub mod voice_gateway;

pub use gateway::{GatewayClient, GatewayError, GatewayEvent, GatewayRateLimiter};
pub use http::HttpClient;
pub use shard::{DisconnectAction, IdentifyLimiter, ShardBackoff, ShardCoordinator, ShardStatus};
pub use state::{ChannelData, GuildData, MemberData, MessageData, RoleData, StateStore, UserData};
pub use voice_gateway::{VoiceGatewayClient, VoiceGatewayEvent};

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
