use std::fmt::Display;

use deku::{DekuRead, DekuWrite};

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
#[deku(id_type = "u16")]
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

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct TopicItem {
    length: u8,
    #[deku(count = "length")]
    name: Vec<u8>,
    // _tag_buffer: u8,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]

pub struct TopicArray {
    length: u8,
    #[deku(count = "length - 1")]
    topics: Vec<TopicItem>,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct DescribeTopicPartitionsRequest {
    topics: TopicArray,
    response_partition_limit: u32,
    cursor: u8,
    _tag_buffer: u8,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct KafkaMessageHeaderV2 {
    pub api_key: RequestType,
    pub api_version: u16,
    pub correlation_id: u32,
    pub client_id: ClientId,
    _tag_buffer: u8,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]

pub struct ClientId {
    length: u16,
    #[deku(count = "length")]
    content: Vec<u8>, // Todo, impl display, I believe this is always a string
}

impl Display for ClientId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        todo!()
    }
}
