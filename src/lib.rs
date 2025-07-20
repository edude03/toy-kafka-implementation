use deku::{DekuRead, DekuWrite};

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
struct KafkaMessage {
    message_size: u32,
    request_api_key: u16,
    request_api_version: u16,
    correlation_id: u32,
}

#[derive(Debug, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct ApiVersionItem {
    pub api_key: u16,
    pub min_version: u16,
    pub max_version: u16,
    pub tag_buffer: u8,
}

#[derive(Debug, DekuWrite)]
#[deku(endian = "big")]
pub struct ApiVersionReplySuccess {
    #[deku(update = "self.items.len()")]
    pub array_length: u8,
    #[deku(count = "array_length")]
    pub items: Vec<ApiVersionItem>,
    pub throttle_time: u32,
    pub tag_buffer: u8,
}
