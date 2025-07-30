use deku::prelude::*;

use crate::kafka_types::{compactarray::CompactArray, uuid::UUID};

pub mod cluster_metadata;
pub mod handlers;
pub mod kafka_types;

use kafka_types::compactstring::CompactString;

pub const UNKNOWN_TOPIC_OR_PARTITION: u16 = 3;

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
#[deku(id_type = "u16")]
pub enum RequestType {
    #[deku(id = "1")]
    Fetch,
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
    pub correlation_id: i32,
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
    pub name: CompactString,
    _tag_buffer: u8,
}

type TopicArray = CompactArray<TopicItem>;

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct DescribeTopicPartitionsRequest {
    pub topics: TopicArray,
    pub response_partition_limit: u32,
    pub cursor: u8,
    _tag_buffer: u8,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct KafkaMessageHeaderV2 {
    pub api_key: RequestType,
    pub api_version: u16,
    pub correlation_id: i32,
    pub client_id: ClientId,
    _tag_buffer: u8,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct ApiVersionRequestBody {
    pub client_id: CompactString,
    pub version: CompactString,
    pub _tag_buffer: u8,
}

// Apparently the header doesn't have error code like the "Normal" header :/
#[derive(Debug, DekuWrite)]
#[deku(endian = "big")]
pub struct DescribeTopicPartitionsResponseHeader {
    pub correlation_id: i32,
    pub _tag_buffer: u8,
}

// Hmm, the original type doesn't have length -1 like most CompactArray items do
// TODO: double check this still works
type DescribeTopicPartitionsV0TopicArray = CompactArray<DescribeTopicPartitionsV0TopicArrayItem>;

#[derive(DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
// TODO: Parameterize for clientid which is u16
// Its actually an (unsigned? non=nullable?) VarInt
pub struct ClientId {
    length: u16,
    #[deku(count = "length")]
    contents: Vec<u8>, // utf8
}

impl std::fmt::Debug for ClientId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClientId")
            .field("value", &String::from_utf8_lossy(&self.contents))
            .finish()
    }
}

#[derive(Debug, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct DescribeTopicPartitionsV0TopicArrayItem {
    pub error_code: u16,
    pub topic_name: CompactString,
    pub topic_id: UUID,    // 16 byte UUID
    pub is_internal: bool, // 1 byte
    pub partitions: PartitionResponseArray,

    // TODO: Implement operations
    pub operations: u32,
    pub _tag_buffer: u8,
}

// v0
#[derive(Debug, DekuWrite)]
#[deku(endian = "big")]
pub struct DescribeTopicPartitionsResponseBody {
    pub throttle_time: u32,
    pub topics: DescribeTopicPartitionsV0TopicArray,

    // TODO: Figure out how to represent option here, if Some() => return the inner T, else return 0xff
    pub next_cursor: u32, // Option<CompactString>, //CompactString,
    pub _tag_buffer: u8,
}

type BrokerId = i32;
type BrokerIdArray = CompactArray<BrokerId>;

#[derive(Debug, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct PartitionResponse {
    pub error_code: i16,
    pub partition_index: i32,
    pub leader_id: BrokerId,
    pub leader_epoch: i32,
    pub replica_nodes: BrokerIdArray, // brokerId
    pub is_r_nodes: BrokerIdArray,
    pub eligible_leader_replicas: BrokerIdArray, // brokerId
    pub last_known_elr: BrokerIdArray,
    pub offline_replicas: BrokerIdArray,
    pub tag_buffer: u8,
}

type PartitionResponseArray = CompactArray<PartitionResponse>;
