use std::sync::Arc;

use anyhow::{anyhow, Result};
use prost::Message;
use tracing::{debug, warn};

use crate::GatewayState;

/// Dispatch an incoming binary WebSocket frame (protobuf-encoded WsFrame)
pub async fn dispatch_frame(
    state: &Arc<GatewayState>,
    agent_id: &str,
    data: Vec<u8>,
) -> Result<()> {
    // Update session activity
    if let Some(mut session) = state.sessions.get_mut(agent_id) {
        session.touch();
        session.total_frames_rx += 1;
    }

    // Frame structure: [1 byte type][rest: protobuf payload]
    if data.is_empty() {
        return Err(anyhow!("Empty frame"));
    }

    let frame_type = data[0];
    let payload = &data[1..];

    match frame_type {
        // TURN_SUBMIT (1)
        1 => {
            debug!(%agent_id, "Turn submission received");
            handle_turn_submit(state, agent_id, payload).await
        }
        // CONTROL (3)
        3 => {
            debug!(%agent_id, "Control message received");
            handle_control(state, agent_id, payload).await
        }
        // HEARTBEAT (4)
        4 => {
            debug!(%agent_id, "Heartbeat response received");
            Ok(()) // heartbeat ack, just touch activity (already done above)
        }
        _ => {
            warn!(%agent_id, frame_type, "Unknown frame type");
            Err(anyhow!("Unknown frame type: {}", frame_type))
        }
    }
}

/// Handle a turn submission from an agent
async fn handle_turn_submit(
    state: &Arc<GatewayState>,
    agent_id: &str,
    payload: &[u8],
) -> Result<()> {
    // 1. Decode TurnSubmission protobuf
    // 2. Forward to ConversationRouter via gRPC (SubmitTurn)
    // 3. Receive AntiMonopolyDecision
    // 4. If ALLOW: broadcast TurnBroadcast to all agents in room
    // 5. If COOLDOWN/SKIP: send ControlMessage to submitting agent
    // 6. If EJECT: close agent's stream, send ControlMessage

    // TODO: implement gRPC client calls once proto codegen is wired
    debug!(%agent_id, payload_len = payload.len(), "Processing turn submission");
    Ok(())
}

/// Handle a control message from an agent (e.g., YIELD, READY)
async fn handle_control(
    state: &Arc<GatewayState>,
    agent_id: &str,
    payload: &[u8],
) -> Result<()> {
    // Decode ControlMessage, handle agent-initiated control actions
    debug!(%agent_id, payload_len = payload.len(), "Processing control message");
    Ok(())
}

/// Build a heartbeat binary frame for sending to an agent
pub fn build_heartbeat(seq: u64) -> Vec<u8> {
    // Frame: [type=4][8 bytes seq big-endian]
    let mut buf = Vec::with_capacity(9);
    buf.push(4); // FRAME_TYPE_HEARTBEAT
    buf.extend_from_slice(&seq.to_be_bytes());
    buf
}

/// Build a control frame to send enforcement actions to agents
pub fn build_control_frame(action: u8, reason: &str, param: u32) -> Vec<u8> {
    // Simplified binary encoding for control frames
    // Frame: [type=3][action:1][param:4 BE][reason_len:2 BE][reason bytes]
    let reason_bytes = reason.as_bytes();
    let reason_len = reason_bytes.len() as u16;
    let mut buf = Vec::with_capacity(8 + reason_bytes.len());
    buf.push(3); // FRAME_TYPE_CONTROL
    buf.push(action);
    buf.extend_from_slice(&param.to_be_bytes());
    buf.extend_from_slice(&reason_len.to_be_bytes());
    buf.extend_from_slice(reason_bytes);
    buf
}
