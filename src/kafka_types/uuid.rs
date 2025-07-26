use deku::{DekuRead, DekuWrite};

#[derive(Debug, DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct UUID([u8; 16]);
