use std::{
    io::BufReader,
    io::{self, Seek, Write},
    path::PathBuf,
    str::FromStr,
};
/// A Write+Seek wrapper that logs all bytes written to it.
struct LoggingWrite<W: Write + Seek> {
    inner: W,
    label: &'static str,
}

impl<W: Write + Seek> LoggingWrite<W> {
    fn new(inner: W, label: &'static str) -> Self {
        Self { inner, label }
    }
}

impl<W: Write + Seek> Write for LoggingWrite<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        println!("[{}] wrote bytes: {:02x?}", self.label, &buf[..n]);
        Ok(n)
    }
    fn flush(&mut self) -> io::Result<()> {
        self.inner.flush()
    }
}

impl<W: Write + Seek> Seek for LoggingWrite<W> {
    fn seek(&mut self, pos: io::SeekFrom) -> io::Result<u64> {
        self.inner.seek(pos)
    }
}

//use crate::kafka_types::uuid::UUID;
use crate::kafka_types::{uuid::UUID, varint::VarInt};

use crc32c::crc32c;
use deku::{no_std_io, writer::Writer, DekuContainerRead, DekuRead, DekuWrite, DekuWriter};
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
    pub index: u32,
    pub topic_name: CompactString, // Shouldn't let KafkaTypes leak in here ideally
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

// https://kafka.apache.org/documentation/#recordbatch
#[derive(Debug, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct RecordBatch {
    pub base_offset: u64,
    pub batch_length: u32,
    pub partition_leader_epoch: u32,
    #[deku(assert_eq = "0x02")]
    pub magic_byte: u8,
    pub crc: u32,
    pub attributes: u16,
    pub last_offset_delta: u32,
    pub base_timestamp: u64,
    pub max_timestamp: u64,
    pub producer_id: i64,
    pub producer_epoch: i16,
    pub base_sequence: i32,
    pub record_len: i32, // TODO, this could be a compactarray if the size becomes generic
    // TODO: Figure out if the records are always in the same order on disk so we can atleast seperate partition records from topic records
    #[deku(count = "record_len")]
    pub records: Vec<Record>, //pub records: CompactArray<Record>,
}

impl DekuWriter<deku::ctx::Endian> for RecordBatch {
    fn to_writer<W: no_std_io::Write + deku::no_std_io::Seek>(
        &self,
        writer: &mut deku::writer::Writer<W>,
        ctx: deku::ctx::Endian,
    ) -> Result<(), deku::DekuError> {
        self.base_offset.to_writer(writer, ctx)?;

        //ah shit, here we go again
        let cursor = std::io::Cursor::new(vec![]);
        // Wrap the cursor in LoggingWrite to log all writes
        let mut logging_cursor = LoggingWrite::new(cursor, "batch_cursor");
        let mut batch_writer = Writer::new(&mut logging_cursor);

        // self.batch_length.to_writer(&mut batch_writer, ctx)?;

        self.partition_leader_epoch
            .to_writer(&mut batch_writer, ctx)?;
        self.magic_byte.to_writer(&mut batch_writer, ctx)?;

        let c = std::io::Cursor::new(vec![]);
        // Wrap the c cursor in LoggingWrite to log all writes
        let mut logging_c = LoggingWrite::new(c, "crc_buf");
        let mut buf = Writer::new(&mut logging_c);

        // The CRC is all the fields below CRC apparently?
        //self.crc.to_writer(&mut batch_writer, ctx)?;
        debug!("[crc_buf] writing attributes: {:x?}", self.attributes);
        self.attributes.to_writer(&mut buf, ctx)?;
        debug!(
            "[crc_buf] writing last_offset_delta: {:x?}",
            self.last_offset_delta
        );
        self.last_offset_delta.to_writer(&mut buf, ctx)?;
        debug!(
            "[crc_buf] writing base_timestamp: {:x?}",
            self.base_timestamp
        );
        self.base_timestamp.to_writer(&mut buf, ctx)?;
        debug!("[crc_buf] writing max_timestamp: {:x?}", self.max_timestamp);
        self.max_timestamp.to_writer(&mut buf, ctx)?;
        debug!("[crc_buf] writing producer_id: {:x?}", self.producer_id);
        self.producer_id.to_writer(&mut buf, ctx)?;
        debug!(
            "[crc_buf] writing producer_epoch: {:x?}",
            self.producer_epoch
        );
        self.producer_epoch.to_writer(&mut buf, ctx)?;
        debug!("[crc_buf] writing base_sequence: {:x?}", self.base_sequence);
        self.base_sequence.to_writer(&mut buf, ctx)?;

        // Count the number of records on the way out
        let record_len = self.records.len().saturating_add(0) as i32;
        record_len.to_writer(&mut buf, ctx)?;
        //self.record_len.to_writer(&mut buf, ctx)?;
        self.records.to_writer(&mut buf, ctx)?;

        // Unwrap the logging writer to get the inner cursor, then get the bytes
        let c = logging_c.inner;
        let lol = c.into_inner();

        let crc = crc32c(&lol);
        // trace!(
        //     "baselength is {} and we wrote {} bytes into the crc buffer",
        //     self.batch_length,
        //     lol.len()
        // );
        tracing::trace!("CRC32-C is {:02x?}", crc);

        crc.to_writer(&mut batch_writer, ctx)?;
        lol.to_writer(&mut batch_writer, ctx)?;
        batch_writer.finalize()?;

        let batch = logging_cursor.inner.into_inner();

        let batch_len = batch.len() as u32;
        debug!("batch len is {batch_len}");
        batch_len.to_writer(writer, ctx)?;
        writer.write_bytes(&batch)?;

        Ok(())
    }
}

// Should be implemented as a map for random access, but in practice this is fine
#[derive(Debug, DekuRead, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct Header {
    pub key_len: i32,
    #[deku(count = "key_len")]
    pub key: Vec<u8>,
    pub value_len: i32,
    #[deku(count = "value_len")]
    pub value: Vec<u8>,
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
    #[deku(count = "value_length.0")]
    pub value: Vec<u8>,
    header_count: u8,
    #[deku(count = "header_count")]
    pub header: Vec<Header>,
}

#[derive(Debug, DekuRead, DekuWrite)]
#[deku(endian = "big")]
pub struct KafkaRecord {
    // Hack, read in frame_version and t since all records seem to have them
    // That way we can extract t, and automatically have Value be the correct type
    // The problem being that frameversion comes before T, but we need T to figure out what the rest of the Record
    // should be, otherwise could parse directly into a record value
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
            Ok((_offset, rb)) => {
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
// and maybe impl it on the metadata its self so that the finding can be done outside too.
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
        // Generate this by running yaml-to-bin
        let data = include_bytes!("../kafka-cluster-metadata.bin");

        env_logger::init();
        let (leftover, foo) = RecordBatch::from_bytes((data, 0)).unwrap();

        let (_, bar) = RecordBatch::from_bytes((leftover.0, 0)).unwrap();

        trace!("{:#?}", foo);
        trace!("{:#?}", bar);
    }

    // #[test]
    // fn test_decoder() {
    //     let data = include_bytes!("../00000000000000000000.log");

    //     env_logger::init();
    //     let (_, foo) = RecordBatch::from_bytes((data, 0)).unwrap();

    //     trace!("{foo:?}")
    // }
}
