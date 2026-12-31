use futures_util::{SinkExt, StreamExt};
use rustcord_core::voice_gateway::{VoiceGatewayClient, VoiceGatewayEvent};
use tokio::net::TcpListener;
use tokio::time::Duration;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::Message as WsMessage;

#[tokio::test]
async fn test_voice_gateway_lifecycle_and_events() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        // Send HELLO
        let hello = serde_json::json!({
            "op": 8,
            "d": {
                "heartbeat_interval": 1000.0
            }
        }).to_string();
        ws.send(WsMessage::Text(hello)).await.unwrap();

        // Read Identify
        let msg = ws.next().await.unwrap().unwrap();
        let val: serde_json::Value = serde_json::from_str(&msg.to_string()).unwrap();
        assert_eq!(val["op"], 0);

        // Send READY
        let ready = serde_json::json!({
            "op": 2,
            "d": {
                "ssrc": 12345,
                "ip": "127.0.0.1",
                "port": 50000,
                "modes": ["xsalsa20_poly1305"]
            }
        }).to_string();
        ws.send(WsMessage::Text(ready)).await.unwrap();

        // Read Select Protocol
        let msg = ws.next().await.unwrap().unwrap();
        let val: serde_json::Value = serde_json::from_str(&msg.to_string()).unwrap();
        assert_eq!(val["op"], 1);

        // Send SESSION_DESCRIPTION
        let sess_desc = serde_json::json!({
            "op": 4,
            "d": {
                "mode": "xsalsa20_poly1305",
                "secret_key": [1, 2, 3, 4],
                "dave_protocol_version": 1
            }
        }).to_string();
        ws.send(WsMessage::Text(sess_desc)).await.unwrap();

        // Read Heartbeat
        let msg = ws.next().await.unwrap().unwrap();
        let val: serde_json::Value = serde_json::from_str(&msg.to_string()).unwrap();
        assert_eq!(val["op"], 3);

        // Send Heartbeat Ack
        let ack = serde_json::json!({
            "op": 6,
            "d": 123456789
        }).to_string();
        ws.send(WsMessage::Text(ack)).await.unwrap();

        // Send binary message
        let mut bin_frame = vec![0, 1, 25]; // seq_ack = 1, op = 25 (MLS_EXTERNAL_SENDER)
        bin_frame.extend_from_slice(b"test-payload");
        ws.send(WsMessage::Binary(bin_frame)).await.unwrap();

        // Close
        ws.close(Some(CloseFrame {
            code: CloseCode::Normal,
            reason: "Done".into(),
        })).await.unwrap();
    });

    let client = VoiceGatewayClient::connect(&format!("ws://{}", addr), 5.0).await.unwrap();
    assert!(client.is_open());

    // 1. Hello
    let ev = client.recv_event().await.unwrap();
    match ev {
        VoiceGatewayEvent::Hello { heartbeat_interval_ms, .. } => {
            assert_eq!(heartbeat_interval_ms, 1000);
        }
        other => panic!("Expected Hello, got {:?}", other),
    }

    // Send Identify
    client.send_identify(111, 222, "sess-1", "token-1", 1).await.unwrap();

    // 2. Ready
    let ev = client.recv_event().await.unwrap();
    match ev {
        VoiceGatewayEvent::Ready { ssrc, ip, port, modes, .. } => {
            assert_eq!(ssrc, 12345);
            assert_eq!(ip, "127.0.0.1");
            assert_eq!(port, 50000);
            assert_eq!(modes, vec!["xsalsa20_poly1305"]);
        }
        other => panic!("Expected Ready, got {:?}", other),
    }

    // Send Select Protocol
    client.send_select_protocol("127.0.0.1", 50000, "xsalsa20_poly1305").await.unwrap();

    // 3. SessionDescription
    let ev = client.recv_event().await.unwrap();
    match ev {
        VoiceGatewayEvent::SessionDescription { mode, secret_key, dave_protocol_version, .. } => {
            assert_eq!(mode, "xsalsa20_poly1305");
            assert_eq!(secret_key, vec![1, 2, 3, 4]);
            assert_eq!(dave_protocol_version, 1);
        }
        other => panic!("Expected SessionDescription, got {:?}", other),
    }

    // 4. HeartbeatAck
    let ev = client.recv_event().await.unwrap();
    match ev {
        VoiceGatewayEvent::HeartbeatAck { .. } => {
            assert!(client.latency() >= 0.0);
            assert!(client.average_latency() >= 0.0);
        }
        other => panic!("Expected HeartbeatAck, got {:?}", other),
    }

    // 5. BinaryMessage
    let ev = client.recv_event().await.unwrap();
    match ev {
        VoiceGatewayEvent::BinaryMessage { seq_ack, op, payload } => {
            assert_eq!(seq_ack, 1);
            assert_eq!(op, 25);
            assert_eq!(payload, b"test-payload");
            assert_eq!(client.seq_ack(), 1);
        }
        other => panic!("Expected BinaryMessage, got {:?}", other),
    }

    // 6. Closed
    let ev = client.recv_event().await.unwrap();
    match ev {
        VoiceGatewayEvent::Closed { code, .. } => {
            assert_eq!(code, 1000);
            assert!(!client.is_open());
        }
        other => panic!("Expected Closed, got {:?}", other),
    }

    server.await.unwrap();
}
