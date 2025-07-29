use std::{io::BufReader, path::PathBuf, str::FromStr};

//use crate::kafka_types::uuid::UUID;
use crate::kafka_types::{uuid::UUID, varint::VarInt};

use deku::{no_std_io, DekuContainerRead, DekuRead, DekuReader, DekuWrite, DekuWriter};
use tokio::{fs::File, io::AsyncReadExt};
use tracing::{debug, trace};
use zerocopy::IntoBytes;

use crate::kafka_types::compactstring::CompactString;

const BASE_LOG_PATH: &'static str = "/tmp/kraft-combined-logs";
const CLUSTER_METADATA_PATH: &'static str = "__cluster_metadata-0/00000000000000000000.log";

fn compute_log_path(topic_name: &CompactString, partition_index: u32) -> PathBuf {
    // TODO: I don't know how the zeros are calculated, but in the test
    // case it's always zero
    format!("{topic_name}-{partition_index}/00000000000000000000.log").into()
}

// TODO: Rename this struct and the module it's in. It's not really cluster metadata but more like kafka log files
pub struct OnDiskPartition {
    index: u32,
    topic_name: CompactString, // Shouldn't let KafkaTypes leak in here ideally
    pub records: Vec<RecordBatch>,
}

impl OnDiskPartition {
    pub async fn new(index: u32, topic_name: CompactString) -> Result<Self, ()> {
        // HACK: For the tests the path is hardcoded essentially
        // TODO:
        // HELP: Find a clean way to hydrate these without having to pass the path down
        // Into the request handler
        let prefix = PathBuf::from_str(&BASE_LOG_PATH).unwrap();
        let path = prefix.join(compute_log_path(&topic_name, index));

        let records = read_metadata_file(path).await?;
        Ok(Self {
            index,
            topic_name,
            records,
        })
    }
}

// // Dumb because still badly designed :sweatsmile: as mentioned in other comments this needs
// // to be rewritten in more of a state machine sauga style that takes the progression of information into account
// pub async fn get_topic_records_by_name(
//     topic_name: &CompactString,
//     // I'm usually again Option<Vec, but at least for now I'd like to reuse this method to know if a topic exists or not -
//     // Yes, that could also be expressed via the error type, but philosophically, its not an error if it doesn't exist
// ) -> Result<Option<Vec<RecordBatch>>, ()> {
//     let metadata = dumb_find_topic_metadata_by_name(topic_name).await?;

//     // If it's none we can return the original value. Hurray FP
//     // We're relying here on the caller only wanting the first partition, again, need to come up with a better design for this part specifically
//     let partition_record = metadata.map(|r| {
//         let res = r
//             .records
//             .iter()
//             .find_map(|r| { if matches!(r.value, RecordValue::PartitionRecord) { Some(r.value)}});
//     ));

//     // match res {
//     //     Some(RecordValue)
//     // }

//     // I realized after writing this, if I'm going to be lazy might as well go all the way and hardcode the partition id instead of looking at the metadata,
//     // since I was
//     let p = OnDiskPartition::new(0, topic_name)

//     Ok(None)
// }

// https://kafka.apache.org/documentation/#recordbatch
#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct RecordBatch {
    base_offset: u64,
    batch_length: u32,
    partition_leader_epoch: u32,
    magic_byte: u8,
    crc: i32,
    attributes: u16,
    last_offset_delta: u32,
    base_timestamp: u64,
    max_timestamp: u64,
    producer_id: u64,
    producer_epoch: u16,
    base_sequence: u32,
    record_len: u32, // TODO, this could be a compactarray if the size becomes generic
    // TODO: Figure out if the records are always in the same order on disk so we can atleast seperate partition records from topic records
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

// - .base_offset (4611686018447591525)
// remote: [tester::#EG2] [Decoder]         - .batch_length (1819045664)
// remote: [tester::#EG2] [Decoder]         - .partition_leader_epoch (1382381157)
// remote: [tester::#EG2] [Decoder]         - .magic_byte (114)
// remote: [tester::#EG2] [Decoder]         - .crc (1936007237)

#[derive(Debug, DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct Record {
    length: VarInt,
    attributes: u8,
    timestamp_delta: VarInt,
    offset_delta: VarInt,
    key: CompactString,
    value_length: VarInt,
    #[deku(count = "value_length.0")]
    pub value: Vec<u8>,
    header_array_count: u8,
}

#[derive(Debug, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct KafkaRecord {
    // Hack, read in frame_version and t since all records seem to have them
    // That way we can extract t, and automatically have Value be the correct type
    // These three fields should really be part of the RecordValue, but again I think this is ok
    frame_version: u8,
    t: u8,
    // End hack
    #[deku(ctx = "*t")]
    pub value: RecordValue,
}

impl std::convert::TryFrom<Vec<u8>> for KafkaRecord {
    type Error = deku::DekuError;

    fn try_from(value: Vec<u8>) -> Result<Self, Self::Error> {
        Self::from_bytes((value.as_bytes(), 0)).map(|(_, r)| r)
    }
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
        dictionary_length: u8,
        #[deku(count = "dictionary_length.saturating_sub(1)")]
        dictionary: Vec<[u8; 16]>,
        tagged_field_count: u8,
    },
}

// Gets called everytime you read from the metadata, which is dumb
async fn read_metadata_file(path: PathBuf) -> Result<Vec<RecordBatch>, ()> {
    // Load up the cluster metadata
    // TODO: Make the path settable
    debug!("Opening {path:?} for log file");

    let mut metadata = File::open(path).await.unwrap();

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
            Err(e) => {
                debug!("Got a deku error {e:?}");
                break;
            }
        }
    }

    Ok(batches)
}

// Called dumb because I haven't even started writing it and I know it's not designed properly
pub async fn dumb_find_topic_metadata_by_name(
    target_topic_name: &CompactString,
) -> Result<Option<RecordBatch>, ()> {
    let batches =
        read_metadata_file(format!("{BASE_LOG_PATH}/{CLUSTER_METADATA_PATH}").into()).await?;

    let res = batches.into_iter().find(|rb| {
        rb.records.iter().any(|r| {
            let kr = KafkaRecord::from_bytes((r.value.as_bytes(), 0)).map(|(_, kr)| kr.value);

            if let Ok(RecordValue::TopicRecord { topic_name, .. }) = kr {
                topic_name == *target_topic_name
            } else {
                false
            }
        })
    });

    Ok(res)
}

// Called dumb because it's implemented just like the _by_name version that sucks
// one improvement would be to make it functional -> move the reading of metadata out of here
// and maybe impl it on the metadata itsself so that the finding can be done outside too.
// That way, we could also have small functions - split the reading, finding and computing of the path to some
// higher function that knows _which_ metadata is needed for the current task
pub async fn dumb_find_topic_by_uuid(target_topic_uuid: &UUID) -> Result<Option<RecordBatch>, ()> {
    let batches =
        read_metadata_file(format!("{BASE_LOG_PATH}/{CLUSTER_METADATA_PATH}").into()).await?;

    trace!("batches: {batches:#?}");

    let res = batches.into_iter().find(|rb| {
        rb.records.iter().any(|r| {
            let kr = KafkaRecord::from_bytes((r.value.as_bytes(), 0)).map(|(_, r)| r.value);

            if let Ok(RecordValue::TopicRecord { topic_id, .. }) = kr {
                trace!("current topic_id, {topic_id:?} target {target_topic_uuid:?}");
                topic_id == *target_topic_uuid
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
    use tracing::trace;

    use crate::cluster_metadata::RecordBatch;

    #[test]
    fn basic() {
        let data = include_bytes!("../kafka-cluster-metadata.bin");

        env_logger::init();
        let (leftover, foo) = RecordBatch::from_bytes((data, 0)).unwrap();

        let (leftover, bar) = RecordBatch::from_bytes((leftover.0, 0)).unwrap();

        trace!("{:#?}", foo);
        trace!("{:#?}", bar);
        // println!("{:#?}", leftover);
    }

    #[test]
    fn test_decoder() {
        let data = include_bytes!("../00000000000000000000.log");

        env_logger::init();
        let (leftover, foo) = RecordBatch::from_bytes((data, 0)).unwrap();

        trace!("{foo:?}")
    }
}
