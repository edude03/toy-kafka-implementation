use crate::varint::VarInt;
use deku::prelude::*;

use deku::DekuRead;

use crate::CompactString;

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct RecordBatch {
    base_offset: u64,
    batch_length: u32,
    partition_leader_epoch: u32,
    magic_byte: u8,
    crc: u32,
    attributes: u16,
    last_offset_delta: u32,
    base_timestamp: u64,
    max_timestamp: u64,
    producer_id: u64,
    producer_epoch: u16,
    base_sequence: u32,
    records_length: u32, // Normal length
    #[deku(count = "records_length")]
    records: Vec<Record>,
}
#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct Record {
    length: VarInt,
    attributes: u8,
    timestamp_delta: VarInt,
    offset_delta: VarInt,
    key_length: VarInt,
    #[deku(count = "if key_length.0 > 0 { key_length.0 as usize } else { 0 }")]
    key: Vec<u8>,
    value_length: VarInt,

    // Hack, read in frame_version and t since all records seem to have them
    // That way we can extract t, and automatically have Value be the correct type
    // These three fields should really be part of the RecordValue, but again I think this is ok
    frame_version: u8,
    t: u8, //type
    // End hack
    #[deku(ctx = "*t")]
    value: RecordValue,

    headers_array_count: u8,
}
#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian, t: u8", id = "t")]
pub enum RecordValue {
    #[deku(id = "0x0c")]
    FeatureLevel {
        version: u8,
        name: CompactString,
        feature_level: u16,
        tagged_field_count: u8,
    },
    #[deku(id = "0x02")]
    TopicRecord {
        version: u8,
        topic_name: CompactString,
        topic_id: [u8; 16],
        tagged_field_count: u8,
    },
    #[deku(id = "0x03")]
    PartitionRecord {
        version: u8,
        partition_id: u32,
        topic_id: [u8; 16],
        replica_length: u8,
        #[deku(count = "replica_length.saturating_sub(1)")]
        replicas: Vec<u32>,
        in_sync_replica_length: u8,
        #[deku(count = "in_sync_replica_length.saturating_sub(1)")]
        in_sync_replicas: Vec<u32>,
        removing_replica_length: u8,
        #[deku(count = "removing_replica_length.saturating_sub(1)")]
        removing_replicas: Vec<u32>,
        adding_replica_length: u8,
        #[deku(count = "adding_replica_length.saturating_sub(1)")]
        adding_replicas: Vec<u32>,
        leader_id: u32,
        leader_epoch: u32,
        partition_epoch: u32,
        directories_length: u8,
        #[deku(count = "directories_length.saturating_sub(1)")]
        directories: Vec<[u8; 16]>,
        tagged_field_count: u8,
    },
}



#[cfg(test)]
mod tests {
    use deku::DekuContainerRead;
    use env_logger;

    use crate::cluster_metadata::RecordBatch;

    #[test]
    fn basic() {
        let data = include_bytes!("../kafka-cluster-metadata.bin");

        env_logger::init();
        let (leftover, foo) = RecordBatch::from_bytes((data, 0)).unwrap();


        let (leftover, bar) = RecordBatch::from_bytes((leftover.0, 0)).unwrap();

        println!("{:#?}", foo);
        println!("{:#?}", bar);
        // println!("{:#?}", leftover);
    }
}
