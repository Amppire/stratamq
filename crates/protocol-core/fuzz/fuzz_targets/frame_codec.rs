#![no_main]

use bytes::BytesMut;
use libfuzzer_sys::fuzz_target;
use protocol_core::{CodecLimits, FrameCodec};
use tokio_util::codec::Decoder;

fuzz_target!(|data: &[u8]| {
    let mut codec = FrameCodec::new(CodecLimits {
        max_recv_frame_bytes: 64 * 1024,
        max_send_frame_bytes: 64 * 1024,
    });
    let mut buf = BytesMut::from(data);
    while let Ok(Some(_frame)) = codec.decode(&mut buf) {}
});
