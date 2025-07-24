pub mod varint;
use deku::prelude::*;

use crate::{kafka_types::compactarray::CompactArray, varint::VarInt};

pub mod cluster_metadata;
pub mod kafka_types;

pub const UNKNOWN_TOPIC_OR_PARTITION: u16 = 3;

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
    pub length: u8,
    #[deku(count = "length")] // wrong, it's -1, it's a CS
    pub name: Vec<u8>,
    // _tag_buffer: u8,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct TopicArray {
    pub length: u8,
    #[deku(count = "length - 1")]
    pub topics: Vec<CompactString>,
}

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

#[derive(Debug, DekuWrite)]
pub struct DescribeTopicPartitionsV0TopicArray {
    pub length: u8,
    #[deku(count = "length")]
    pub topics: Vec<DescribeTopicPartitionsV0TopicArrayItem>,
}

#[derive(PartialEq, Clone, Debug, DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct CompactString {
    length: u8,
    #[deku(count = "length - 1")]
    contents: Vec<u8>, // utf8
}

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
            .field("length", &self.length)
            .field("contents", &self.contents)
            .field("as string", &String::from_utf8_lossy(&self.contents))
            .finish()
    }
}

#[derive(Debug, DekuWrite, DekuRead, PartialEq)]
#[deku(endian = "big", bit_order = "msb")]
pub struct AuthorizedOperations {
    #[deku(bits = 3)]
    _reserved: u8,
    #[deku(bits = 1)]
    pub read: u8,
    #[deku(bits = 1)]
    pub write: u8,
    #[deku(bits = 1)]
    pub create: u8,
    #[deku(bits = 1)]
    pub delete: u8,
    #[deku(bits = 1)]
    pub alter: u8,
    #[deku(bits = 1)]
    pub describe: u8,
    #[deku(bits = 1)]
    pub describe_configs: u8,
    #[deku(bits = 1)]
    pub alter_confgs: u8,
    #[deku(bits = 21)]
    // first 3 bits are? then 8 bits of content, is 11 of 32
    padding: u32,
}

#[derive(Debug, DekuWrite)]
#[deku(endian = "big")]
pub struct DescribeTopicPartitionsV0TopicArrayItem {
    pub error_code: u16,
    pub topic_name: CompactString,
    pub topic_id: [u8; 16], // 16 byte UUID
    pub is_internal: bool,  // 1 byte
    pub partitions: PartitionResponseArray,
    pub operations: u32,
    pub _tag_buffer: u8,
}

// v0
#[derive(Debug, DekuWrite)]
pub struct DescribeTopicPartitionsResponseBody {
    pub throttle_time: u32,
    pub topics: DescribeTopicPartitionsV0TopicArray,
    pub next_cursor: u8,
    pub _tag_buffer: u8,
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

type BrokerId = i32;

#[derive(Debug, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]

pub struct BrokerIdArray {
    length: u8, // TODO: Impl writer for var int
    #[deku(count = "length - 1")]
    contents: Vec<BrokerId>,
}

impl BrokerIdArray {
    pub fn new(input: Vec<BrokerId>) -> Self {
        Self {
            length: (input.len() as u8) + 1,
            contents: input,
        }
    }
}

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
    pub tag_buffer: i32,
}

#[derive(Debug, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct PartitionResponseArray {
    length: u8, //TODO: Should be varint but I need to impl DekuWrite for it
    #[deku(count = "length")]
    content: Vec<PartitionResponse>,
}

impl Into<PartitionResponseArray> for Vec<PartitionResponse> {
    fn into(self) -> PartitionResponseArray {
        PartitionResponseArray {
            length: (self.len() + 1) as u8,
            content: self,
        }
    }
}

#[cfg(test)]
mod tests {
    use deku::prelude::*;

    use super::*;

    #[test]
    fn bitfield_test() {
        let input = [0x00, 0x00, 0x0d, 0xf8];

        println!("{:b}", u32::from_be_bytes(input));

        let example = AuthorizedOperations {
            _reserved: 0,
            read: 1,
            write: 1,
            create: 1,
            delete: 1,
            alter: 1,
            describe: 0,
            describe_configs: 1,
            alter_confgs: 1,
            padding: 0,
        };

        let bits = example.to_bits().unwrap();
        println!("{}", bits);

        let (rest, val) = AuthorizedOperations::from_bytes((input.as_ref(), 0)).unwrap();

        println!("{:?}", rest);
        assert_eq!(example, val);
    }

    #[test]
    fn describe_topics() {
        let _example = AuthorizedOperations {
            _reserved: 0,
            read: 1,
            write: 1,
            create: 1,
            delete: 1,
            alter: 1,
            describe: 0,
            describe_configs: 1,
            alter_confgs: 1,
            padding: 0,
        };

        let ops = u32::from_be_bytes([0x00, 0x00, 0x0d, 0xf8]);

        let body = DescribeTopicPartitionsResponseBody {
            throttle_time: 0,
            topics: DescribeTopicPartitionsV0TopicArray {
                length: 2, // Hate this
                topics: vec![DescribeTopicPartitionsV0TopicArrayItem {
                    error_code: UNKNOWN_TOPIC_OR_PARTITION,
                    topic_name: CompactString::new("Foo".into()),
                    topic_id: [0x00; 16],
                    is_internal: false,
                    partitions: PartitionResponseArray {
                        length: 0,
                        content: vec![],
                    },
                    operations: ops,
                    _tag_buffer: 0,
                }],
            },
            next_cursor: 255, // is null :/
            _tag_buffer: 0,
        };

        let header = DescribeTopicPartitionsResponseHeader {
            correlation_id: 0,
            _tag_buffer: 0,
        };

        println!("{:02x?}", header.to_bytes());
        println!("{:02x?}", body.to_bytes());
    }
}
