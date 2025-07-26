use deku::{DekuRead, DekuWrite};

#[derive(Debug, DekuRead, DekuWrite, PartialEq, Clone)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct UUID(pub [u8; 16]);
