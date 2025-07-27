use std::io::BufReader;

//use crate::kafka_types::uuid::UUID;
use crate::{
    kafka_types::{compactarray::CompactArray, uuid::UUID},
    varint::{VarInt, VarIntCtx},
};

use deku::{no_std_io, DekuContainerRead, DekuRead, DekuWrite, DekuWriter};
use tokio::{fs::File, io::AsyncReadExt};

use crate::kafka_types::compactstring::CompactString;

const CLUSTER_METADATA_PATH: &'static str =
    "/tmp/kraft-combined-logs/__cluster_metadata-0/00000000000000000000.log";

// https://kafka.apache.org/documentation/#recordbatch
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
    record_len: u32, // TODO, this could be a compactarray if the size becomes generic
    #[deku(count = "record_len")]
    pub records: Vec<Record>, //pub records: CompactArray<Record>,
}

impl DekuWriter<deku::ctx::Endian> for RecordBatch {
    #[doc = " Write type to bytes"]
    fn to_writer<W: no_std_io::Write + deku::no_std_io::Seek>(
        &self,
        writer: &mut deku::writer::Writer<W>,
        ctx: deku::ctx::Endian,
    ) -> Result<(), deku::DekuError> {
        self.base_offset.to_writer(writer, ctx)?;
        self.batch_length.to_writer(writer, ctx)?;
        self.partition_leader_epoch.to_writer(writer, ctx)?;
        self.magic_byte.to_writer(writer, ctx)?;
        self.crc.to_writer(writer, ctx)?;
        self.attributes.to_writer(writer, ctx)?;
        self.last_offset_delta.to_writer(writer, ctx)?;
        self.base_timestamp.to_writer(writer, ctx)?;
        self.max_timestamp.to_writer(writer, ctx)?;
        self.producer_id.to_writer(writer, ctx)?;
        self.producer_epoch.to_writer(writer, ctx)?;
        self.base_sequence.to_writer(writer, ctx)?;
        self.records.to_writer(writer, ctx)?;

        Ok(())
    }
}

#[derive(Debug, DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct Record {
    length: VarInt,
    attributes: u8,
    timestamp_delta: VarInt,
    offset_delta: VarInt,
    key: CompactString,
    value_length: VarInt,

    // Hack, read in frame_version and t since all records seem to have them
    // That way we can extract t, and automatically have Value be the correct type
    // These three fields should really be part of the RecordValue, but again I think this is ok
    frame_version: u8,
    t: u8, //type
    // End hack
    #[deku(ctx = "*t")]
    pub value: RecordValue,

    headers_array_count: u8,
}
#[derive(Debug, DekuRead, DekuWrite)]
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
        topic_id: UUID,
        tagged_field_count: u8,
    },
    #[deku(id = "0x03")]
    PartitionRecord {
        version: u8,
        partition_id: i32,
        topic_id: [u8; 16],
        replica_length: u8,
        #[deku(count = "replica_length.saturating_sub(1)")]
        replicas: Vec<i32>,
        in_sync_replica_length: u8,
        #[deku(count = "in_sync_replica_length.saturating_sub(1)")]
        in_sync_replicas: Vec<i32>,
        removing_replica_length: u8,
        #[deku(count = "removing_replica_length.saturating_sub(1)")]
        removing_replicas: Vec<i32>,
        adding_replica_length: u8,
        #[deku(count = "adding_replica_length.saturating_sub(1)")]
        adding_replicas: Vec<i32>,
        leader_id: i32,
        leader_epoch: i32,
        partition_epoch: i32,
        directories_length: u8,
        #[deku(count = "directories_length.saturating_sub(1)")]
        directories: Vec<[u8; 16]>,
        tagged_field_count: u8,
    },
}

// Gets called everytime you read from the metadata, which is dumb
async fn read_metadata_file() -> Result<Vec<RecordBatch>, ()> {
    // Load up the cluster metadata
    // TODO: Make the path settable
    let mut metadata = File::open(CLUSTER_METADATA_PATH).await.unwrap();

    // Zerocopy is out the window anyway it seems :'(
    // How this should probably work is it should yield a stream of futures of recordbatch, such that the underlying
    // File is only read as each RB is looked at
    let mut buf = vec![];
    metadata.read_to_end(&mut buf).await.unwrap();
    let mut input = deku::noseek::NoSeek::new(BufReader::new(buf.as_slice()));
    let mut batches = vec![];

    loop {
        match RecordBatch::from_reader((&mut input, 0)) {
            Ok((_, rb)) => {
                batches.push(rb);
            }
            Err(_) => break,
        }
    }

    Ok(batches)
}

// Called dumb because I haven't even started writing it and I know it's not designed properly
pub async fn dumb_find_topic_by_name(
    target_topic_name: &CompactString,
) -> Result<Option<RecordBatch>, ()> {
    let batches = read_metadata_file().await?;

    let res = batches.into_iter().find(|rb| {
        rb.records.iter().any(|r| {
            if let RecordValue::TopicRecord { topic_name, .. } = &r.value {
                *topic_name == *target_topic_name
            } else {
                false
            }
        })
    });

    Ok(res)
}

// Called dumb because it's implemented just like the _by_name version that sucks
pub async fn dumb_find_topic_by_uuid(target_topic_uuid: &UUID) -> Result<Option<RecordBatch>, ()> {
    let batches = read_metadata_file().await?;

    // println!("batches: {batches:?}");

    let res = batches.into_iter().find(|rb| {
        rb.records.iter().any(|r| {
            if let RecordValue::TopicRecord { topic_id, .. } = &r.value {
                println!("current topic_id, {topic_id:?} target {target_topic_uuid:?}");
                *topic_id == *target_topic_uuid
            } else {
                false
            }
        })
    });

    Ok(res)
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
