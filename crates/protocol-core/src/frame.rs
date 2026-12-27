use crate::{Opcode, ProtocolError};
use bytes::{Buf, BufMut, Bytes, BytesMut};

pub const FRAME_HEADER_LEN: usize = 24;
pub const PROTOCOL_VERSION_DRAFT0: u8 = 0x00;

bitflags::bitflags! {
    #[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
    pub struct FrameFlags: u8 {
        const COMPRESSED = 1 << 0;
        const ERROR      = 1 << 1;
        const FIN        = 1 << 2;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameHeader {
    pub version: u8,
    pub flags: FrameFlags,
    pub opcode: Opcode,
    pub stream_id: u32,
    pub request_id: u64,
    pub payload_len: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Frame {
    pub header: FrameHeader,
    pub payload: Bytes,
}

impl FrameHeader {
    pub fn encode(&self, dst: &mut BytesMut) {
        dst.put_u8(self.version);
        dst.put_u8(self.flags.bits());
        dst.put_u16(u16::from(self.opcode));
        dst.put_u32(self.stream_id);
        dst.put_u64(self.request_id);
        dst.put_u32(self.payload_len);
        dst.put_u32(0); // 4-byte reserved / padding
    }

    pub fn decode(src: &[u8]) -> Result<Self, ProtocolError> {
        if src.len() < FRAME_HEADER_LEN {
            return Err(ProtocolError::MalformedPayload(
                "Truncated frame header".into(),
            ));
        }
        let mut buf = src;
        let version = buf.get_u8();
        if version != PROTOCOL_VERSION_DRAFT0 {
            return Err(ProtocolError::InvalidVersion {
                expected: PROTOCOL_VERSION_DRAFT0,
                actual: version,
            });
        }
        let raw_flags = buf.get_u8();
        let flags = FrameFlags::from_bits(raw_flags).ok_or_else(|| {
            ProtocolError::MalformedPayload(format!("Unknown frame flags: 0x{raw_flags:02X}"))
        })?;
        let raw_opcode = buf.get_u16();
        let opcode = Opcode::from(raw_opcode);
        let stream_id = buf.get_u32();
        let request_id = buf.get_u64();
        let payload_len = buf.get_u32();
        let reserved = buf.get_u32();

        if reserved != 0 {
            return Err(ProtocolError::MalformedPayload(
                "reserved bytes must be zero".into(),
            ));
        }

        Ok(Self {
            version,
            flags,
            opcode,
            stream_id,
            request_id,
            payload_len,
        })
    }
}
