use deku::{DekuRead, DekuWrite};

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
#[deku(id_type = "u8")]
pub enum RequestType {
    #[deku(id = "18")]
    ApiVersions,
    #[deku(id = "75")]
    DescribeTopicPartitions,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct KafkaMessage {
    pub message_size: u32,
    pub request_api_key: RequestType,
    pub request_api_version: u16,
    pub correlation_id: u32,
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
