use std::path::Display;

use deku::{DekuRead, DekuWrite};

#[derive(PartialEq, Clone, DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct CompactString {
    length: u8,
    #[deku(count = "length.saturating_sub(1)")]
    contents: Vec<u8>, // utf8
}

impl CompactString {
    pub fn new(s: String) -> Self {
        let bytes = s.into_bytes();
        let len = bytes.len() + 1;
        let length = len as u8;
        CompactString {
            length,
            contents: bytes,
        }
    }
}

impl std::fmt::Display for CompactString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&String::from_utf8_lossy(&self.contents))
    }
}

impl std::fmt::Debug for CompactString {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CompactString")
            .field("length", &self.length)
            .field("contents", &self.contents)
            .field("value", &String::from_utf8_lossy(&self.contents))
            .finish()
    }
}

#[derive(PartialEq, Clone, Debug, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct CompactStringNoCtx {
    length: u8,
    #[deku(count = "length - 1")]
    contents: Vec<u8>, // utf8
}

impl CompactStringNoCtx {
    pub fn new(s: String) -> Self {
        let bytes = s.into_bytes();
        let len = bytes.len() + 1;
        let length = len as u8;
        CompactStringNoCtx {
            length,
            contents: bytes,
        }
    }
}

#[derive(PartialEq, Clone, Debug, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct CompactStringCursor {
    length: u8,
    #[deku(count = "length - 1")]
    contents: Vec<u8>, // utf8
}
