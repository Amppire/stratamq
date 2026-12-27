use num_enum::{FromPrimitive, IntoPrimitive};

#[repr(u16)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, IntoPrimitive, FromPrimitive)]
pub enum Opcode {
    Hello = 0x0001,
    Welcome = 0x0002,
    Auth = 0x0003,
    Ping = 0x0004,
    Metadata = 0x0010,
    Publish = 0x0100,
    PublishBatch = 0x0101,
    PublishResult = 0x0102,
    Subscribe = 0x0200,
    Subscribed = 0x0201,
    Demand = 0x0210,
    WindowUpdate = 0x0211,
    DeliverBatch = 0x0220,
    AckBatch = 0x0230,
    Nack = 0x0231,
    ExtendLease = 0x0232,
    Seek = 0x0240,
    CommitCursor = 0x0241,
    CreateReplay = 0x0300,
    BeginOperation = 0x0310,
    CommitOperation = 0x0311,
    Hint = 0x03F0,
    Error = 0x7FFE,
    Goaway = 0x7FFF,
    /// Constructed only by decode for unmapped values; never build directly.
    #[num_enum(catch_all)]
    Unknown(u16),
}
