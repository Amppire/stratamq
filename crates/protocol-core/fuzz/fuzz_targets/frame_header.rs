#![no_main]

use libfuzzer_sys::fuzz_target;
use protocol_core::FrameHeader;

fuzz_target!(|data: &[u8]| {
    let _ = FrameHeader::decode(data);
});
