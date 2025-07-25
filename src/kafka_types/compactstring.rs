use deku::{DekuRead, DekuWrite};

#[derive(PartialEq, Clone, Debug, DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct CompactString {
    length: u32,
    #[deku(count = "length - 1")]
    contents: Vec<u8>, // utf8
}

impl CompactString {
    pub fn new(s: String) -> Self {
        let bytes = s.into_bytes();
        let len = bytes.len() + 1;
        let length = len as u32;
        CompactString {
            length,
            contents: bytes,
        }
    }
}

#[derive(PartialEq, Clone, Debug, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct CompactStringNoCtx {
    length: u32,
    #[deku(count = "length - 1")]
    contents: Vec<u8>, // utf8
}

impl CompactStringNoCtx {
    pub fn new(s: String) -> Self {
        let bytes = s.into_bytes();
        let len = bytes.len() + 1;
        let length = len as u32;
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
