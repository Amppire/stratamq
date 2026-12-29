use crate::{
    CodecLimits, DEFAULT_MAX_FRAME_BYTES, DemandLimits, Frame, FrameFlags, FrameHeader, Opcode,
    PROTOCOL_VERSION_DRAFT0,
    capabilities::Capabilities,
    error::ProtocolError,
    messages::{HelloMessage, WelcomeMessage},
};
use bytes::{Bytes, BytesMut};
use strata_types::SessionId;

pub const PROTOCOL_VERSION: u8 = 0;

#[derive(Debug, Clone)]
pub struct ServerHandshakeConfig {
    pub version: u8,
    pub capabilities: Capabilities,
    pub max_frame_bytes: u32,
    pub max_batch_records: u32,
    pub demand_limits: DemandLimits,
    pub heartbeat_interval: u32,
}

impl Default for ServerHandshakeConfig {
    fn default() -> Self {
        Self {
            version: PROTOCOL_VERSION,
            capabilities: Capabilities::BATCH_PUBLISH | Capabilities::DEMAND_WINDOW,
            max_frame_bytes: 16 * 1024 * 1024,
            max_batch_records: 10_000,
            demand_limits: DemandLimits::default(),
            heartbeat_interval: 30_000,
        }
    }
}

impl ServerHandshakeConfig {
    /// Derive `CodecLimits` from this handshake configuration so the decoder's
    /// receive cap stays consistent with the `max_frame_bytes` advertised in `WELCOME`,
    /// while keeping the outbound startup send budget independent of the inbound cap.
    #[must_use]
    pub fn codec_limits(&self) -> CodecLimits {
        CodecLimits {
            max_recv_frame_bytes: self.max_frame_bytes,
            max_send_frame_bytes: DEFAULT_MAX_FRAME_BYTES,
        }
    }
}

fn truncate_utf8(s: &str, max_bytes: usize) -> &str {
    if s.len() <= max_bytes {
        return s;
    }
    let mut end = max_bytes;
    while end > 0 && !s.is_char_boundary(end) {
        end -= 1;
    }
    &s[..end]
}

/// Strictly validate that the initial handshake frame is `HELLO` and decode its payload.
pub fn decode_hello_frame(frame: &Frame) -> Result<HelloMessage, ProtocolError> {
    if frame.header.opcode != Opcode::Hello {
        return Err(ProtocolError::InvalidOpcode {
            opcode: u16::from(frame.header.opcode),
        });
    }
    let mut payload = frame.payload.clone();
    HelloMessage::decode(&mut payload)
}

/// Construct a `GOAWAY` (`0x7FFF`) frame carrying a UTF-8 diagnostic reason.
#[must_use]
pub fn build_goaway_frame(stream_id: u32, request_id: u64, reason: &str) -> Frame {
    let payload = Bytes::copy_from_slice(reason.as_bytes());
    Frame {
        header: FrameHeader {
            version: PROTOCOL_VERSION_DRAFT0,
            flags: FrameFlags::ERROR | FrameFlags::FIN,
            opcode: Opcode::Goaway,
            stream_id,
            request_id,
            payload_len: payload.len() as u32,
        },
        payload,
    }
}

/// Process an initial `HELLO` frame and return either the encoded `WELCOME` response frame
/// or the protocol error paired with the outbound `GOAWAY` frame to send before closing.
pub fn handle_hello_frame(
    frame: &Frame,
    config: &ServerHandshakeConfig,
) -> Result<Frame, (ProtocolError, Frame)> {
    let result = decode_hello_frame(frame).and_then(|hello| negotiate(&hello, config));
    match result {
        Ok(welcome) => {
            let mut payload = BytesMut::with_capacity(WelcomeMessage::ENCODED_LEN);
            welcome.encode(&mut payload);
            let payload = payload.freeze();
            Ok(Frame {
                header: FrameHeader {
                    version: config.version,
                    flags: FrameFlags::empty(),
                    opcode: Opcode::Welcome,
                    stream_id: frame.header.stream_id,
                    request_id: frame.header.request_id,
                    payload_len: payload.len() as u32,
                },
                payload,
            })
        }
        Err(err) => {
            let max_payload = (config.max_frame_bytes as usize)
                .min(config.codec_limits().max_send_frame_bytes as usize);
            let reason = err.to_string();
            let bounded_reason = truncate_utf8(&reason, max_payload);
            let goaway = build_goaway_frame(
                frame.header.stream_id,
                frame.header.request_id,
                bounded_reason,
            );
            Err((err, goaway))
        }
    }
}

pub fn negotiate(
    hello: &HelloMessage,
    config: &ServerHandshakeConfig,
) -> Result<WelcomeMessage, ProtocolError> {
    // 1. Base protocol compatibility check
    if hello.version != config.version {
        return Err(ProtocolError::InvalidVersion {
            expected: config.version,
            actual: hello.version,
        });
    }

    // 2. Capability negotiation: clear unknown or unsupported bits
    let negotiated_capabilities = hello.capabilities & config.capabilities;

    // 3. Generate session Id
    let session_id = SessionId::new();

    Ok(WelcomeMessage {
        session_id,
        version: config.version,
        capabilities: negotiated_capabilities,
        max_frame_bytes: config.max_frame_bytes,
        max_batch_records: config.max_batch_records,
        demand_limits: config.demand_limits,
        heartbeat_interval: config.heartbeat_interval,
    })
}
