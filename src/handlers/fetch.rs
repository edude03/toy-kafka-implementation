use deku::{DekuContainerRead, DekuContainerWrite, DekuRead, DekuWrite, DekuWriter};
use futures::{future::join_all, StreamExt};
use tracing::{debug, trace};
use zerocopy::IntoBytes;

use crate::{
    cluster_metadata::{self, KafkaRecord, OnDiskPartition, RecordBatch, RecordValue},
    kafka_types::{
        compactarray::CompactArray, compactstring::CompactString, uuid::UUID,
        varint::UnsignedVarInt,
    },
};

// https://kafka.apache.org/protocol.html#The_Messages_Fetch
/*
Fetch Request (Version: 16) => max_wait_ms min_bytes max_bytes isolation_level session_id session_epoch [topics] [forgotten_topics_data] rack_id _tagged_fields
  max_wait_ms => INT32
  min_bytes => INT32
  max_bytes => INT32
  isolation_level => INT8
  session_id => INT32
  session_epoch => INT32
  topics => topic_id [partitions] _tagged_fields
    topic_id => UUID
    partitions => partition current_leader_epoch fetch_offset last_fetched_epoch log_start_offset partition_max_bytes _tagged_fields
      partition => INT32
      current_leader_epoch => INT32
      fetch_offset => INT64
      last_fetched_epoch => INT32
      log_start_offset => INT64
      partition_max_bytes => INT32
  forgotten_topics_data => topic_id [partitions] _tagged_fields
    topic_id => UUID
    partitions => INT32
  rack_id => COMPACT_STRING
 */

// Consts
const UNKNOWN_TOPIC: i16 = 100;

#[derive(Debug, DekuRead)]
#[deku(endian = "big")]
pub struct FetchRequest {
    max_wait_ms: i32,
    min_bytes: i32,
    max_bytes: i32,
    isolation_level: i8,
    session_id: i32,
    session_epoch: i32,
    topics: CompactArray<Topic>,
    forgotten_topics_data: CompactArray<ForgottenTopic>,
    rack_id: CompactString,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
struct Topic {
    topic_id: UUID,
    pub partitions: CompactArray<Partition>,
    _tagged_fields: u8,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]

struct Partition {
    partition: i32,
    current_leader_epoch: i32,
    fetch_offset: i64,
    last_fetched_epoch: i32,
    log_start_offset: i64,
    partition_max_bytes: i32,
}

#[derive(Debug, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
struct ForgottenTopic {
    topic_id: UUID,
    partitions: i32,
    _tagged_fields: u8,
}

/*
Fetch Response (Version: 16) => throttle_time_ms error_code session_id [responses] _tagged_fields
  throttle_time_ms => INT32
  error_code => INT16
  session_id => INT32
  responses => topic_id [partitions] _tagged_fields
    topic_id => UUID
    partitions => partition_index error_code high_watermark last_stable_offset log_start_offset [aborted_transactions] preferred_read_replica records _tagged_fields
      partition_index => INT32
      error_code => INT16
      high_watermark => INT64
      last_stable_offset => INT64
      log_start_offset => INT64
      aborted_transactions => producer_id first_offset _tagged_fields
        producer_id => INT64
        first_offset => INT64
      preferred_read_replica => INT32
      records => COMPACT_RECORDS
*/
#[derive(Debug, DekuWrite)]
#[deku(endian = "big")]
struct FetchResponse {
    throttle_time_ms: i32,
    error_code: i16,
    session_id: i32,
    responses: CompactArray<Response>,
    _tagged_fields: u8,
}

#[derive(Debug, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
pub struct Response {
    pub topic_id: UUID,
    pub partitions: CompactArray<PartitionResponse>,
    _tagged_fields: u8,
}

#[derive(Debug)]
struct PartitionResponse {
    partition_index: i32,
    error_code: i16,
    high_watermark: i64,
    last_stable_offset: i64,
    log_start_offset: i64,
    aborted_transactions: CompactArray<AbortedTransaction>,
    preferred_read_replica: i32,
    records_len: UnsignedVarInt,
    records: Vec<crate::cluster_metadata::RecordBatch>, //CompactArray<RecordBatch>,
    _tagged_fields: u8,
}

impl DekuWriter<deku::ctx::Endian> for PartitionResponse {
    fn to_writer<W: deku::no_std_io::Write + deku::no_std_io::Seek>(
        &self,
        writer: &mut deku::writer::Writer<W>,
        ctx: deku::ctx::Endian,
    ) -> Result<(), deku::DekuError> {
        let mut cursor = std::io::Cursor::new(vec![]);
        let mut inner_writer = deku::writer::Writer::new(&mut cursor);

        self.partition_index.to_writer(writer, ctx)?;
        self.error_code.to_writer(writer, ctx)?;
        self.high_watermark.to_writer(writer, ctx)?;
        self.last_stable_offset.to_writer(writer, ctx)?;
        self.log_start_offset.to_writer(writer, ctx)?;
        self.aborted_transactions.to_writer(writer, ctx)?;
        self.preferred_read_replica.to_writer(writer, ctx)?;

        // self.records_len.to_writer(writer, ctx)?;
        self.records.to_writer(&mut inner_writer, ctx)?;
        let records = cursor.into_inner();
        let record_length = records.len() as u32;
        let uint_len = UnsignedVarInt(record_length as u64);
        trace!("Writing records {records:?}, len {record_length}");
        uint_len.to_writer(writer, ctx)?;
        writer.write_bytes(&records)?;
        self._tagged_fields.to_writer(writer, ctx)?;

        Ok(())
    }
}

// #[derive(Debug, DekuWrite)]
// #[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
// struct PartitionResponseFail {
//     partition_index: i32,
//     error_code: i16,
// }

// #[derive(Debug, DekuWrite)]
// #[deku(endian = "endian", ctx = "endian: deku::ctx::Endian", id_type = "_")]

// enum PartitionResponse {
//     #[deku(id = 123)]
//     Ok(PartitionResponseOK),
//     #[deku(id = 432)]
//     Err(PartitionResponseFail),
// }

#[derive(Debug, DekuWrite)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]
struct AbortedTransaction {
    producer_id: i64,
    first_offset: i64,
    _tagged_fields: u8,
}

// In a request we get a topic_id and an array of partitions, the code historically made
// the assumption there was only 1 partition. For the test cases I believe that'll always be the case
// However, it actually makes the IO code way more complicated. So the idea is, impl find on partition
// so that the logic for getting the partition from disk and searching for it can be separated, then we can
// map partition => (partition_id, RecordBatch)
// Not sure if this is how it _should_ work but I'm trying it out
// async fn find_in_partition(
//     partition_index: u32,
//     topic_name: CompactString,
// ) -> Result<Vec<RecordBatch>, ()> {
//     todo!()
// }

// TODO:
// Should be result, but there isn't really extra type into in it not existing - ie, nothing we can tell kafka other than
// Anyway, this function takes the UUID from the request and finds the name, which is important because unfortunately kafka
// stores the log files in a directory named after the topic
async fn topic_id_to_name(topic_id: UUID) -> Option<CompactString> {
    let result = cluster_metadata::dumb_find_topic_by_uuid(&topic_id).await;

    // HACK: rust and enum extracting is kind of annoying
    if let Ok(Some(result)) = result {
        result.records.into_iter().find_map(|r| {
            let kr = KafkaRecord::from_bytes((r.value.as_bytes(), 0)).map(|(_, r)| r.value);
            if let Ok(RecordValue::TopicRecord { topic_name, .. }) = kr {
                Some(topic_name)
            } else {
                None
            }
        })
    } else {
        None
    }
}

async fn fetch_partition(index: u32, topic_name: CompactString) -> Result<Vec<RecordBatch>, ()> {
    OnDiskPartition::new(index, topic_name)
        .await
        .map(|p| p.records)
}

pub async fn handle_fetch(r: FetchRequest) -> Result<Vec<u8>, ()> {
    trace!("fetch request {r:?}");

    let s = futures::stream::iter(r.topics.content);

    let responses = s
        .then(|t| async move {
            let topic_id = t.topic_id.clone();

            (t, topic_id_to_name(topic_id).await)
        })
        .then(|(topic, result)| async move {
            // Assuming we found the topic in the metadata, we can extract the metadata for each requested partition
            if let Some(topic_name) = result {
                let t = topic.partitions.content.iter().map(|p| async {
                    let topic_name = topic_name.clone();

                    let res = fetch_partition(p.partition as u32, topic_name).await;

                    trace!("Got res! {res:?}");
                    res
                });

                let results = join_all(t).await.into_iter().flatten().collect::<Vec<_>>();

                trace!("{results:?}");

                (topic, Ok::<_, ()>(Some(results)))
            } else {
                (topic, Ok(None))
            }

            // with the cluster metadata, find the topics partition on disk
        })
        .map(|(topic, result)| match result {
            Ok(Some(t)) => Response {
                topic_id: topic.topic_id,
                partitions: t
                    .into_iter()
                    .map(|t| PartitionResponse {
                        partition_index: 0,
                        error_code: 0,
                        high_watermark: 0,
                        last_stable_offset: 0,
                        log_start_offset: 0,
                        aborted_transactions: CompactArray::new(),
                        preferred_read_replica: 100,
                        records_len: UnsignedVarInt((t.len() + 2) as u64),
                        records: t,
                        _tagged_fields: 0,
                    })
                    .collect::<Vec<PartitionResponse>>()
                    .into(),
                _tagged_fields: 0,
            },
            Ok(None) => Response {
                topic_id: topic.topic_id,
                partitions: vec![PartitionResponse {
                    partition_index: 0,
                    error_code: UNKNOWN_TOPIC,
                    high_watermark: 0,
                    last_stable_offset: 0,
                    log_start_offset: 0,
                    aborted_transactions: CompactArray::new(),
                    preferred_read_replica: 0,
                    records_len: UnsignedVarInt(0),
                    records: vec![], //CompactArray::new(), // TODO Compact Records
                    _tagged_fields: 0,
                }]
                .into(),
                _tagged_fields: 0,
            },
            Err(_) => panic!("Can't return error yet"),
        })
        .collect::<Vec<Response>>()
        .await
        .into();

    let res = FetchResponse {
        throttle_time_ms: 0,
        error_code: 0,
        session_id: 123,
        responses: responses,
        _tagged_fields: 0,
    };

    trace!("fetch response {res:?}");

    res.to_bytes().map_err(|_e| ())
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use crate::KafkaMessageHeaderV2;

    use super::*;
    use bytes::Buf;
    use deku::DekuContainerRead;
    use hexlit::hex;

    #[test]
    fn basic() {
        env_logger::init();
        let input = hex!("000000300001001045b4e2f7000c6b61666b612d74657374657200000001f4000000010320000000000000000000000001010100");

        let mut rdr = input.reader();

        let mut message_size = [0x0; 4];
        rdr.read_exact(&mut message_size).unwrap();
        debug!("Message size is {}", u32::from_be_bytes(message_size));

        let mut rdr_wrapper = deku::noseek::NoSeek::new(&mut rdr);

        let header = KafkaMessageHeaderV2::from_reader((&mut rdr_wrapper, 0)).unwrap();

        trace!("{:?}", header);

        // Because we know its a DescribeTopic we'll cheat and read it as such
        let (_, request) = FetchRequest::from_reader((&mut rdr_wrapper, 0)).unwrap();

        trace!("{request:?}");
    }

    #[test]
    fn fetch_unknown_topic() {
        env_logger::init();
        //let input = hex!("000000300001001045b4e2f7000c6b61666b612d74657374657200000001f4000000010320000000000000000000000001010100");
        let input = hex!("00000060000100104c8f91a700096b61666b612d636c6900000001f40000000103200000000000000000000000020000000000000000000000000046310200000000ffffffff000000000000ffffffffffffffffffff0000000000010100");
        let mut rdr = input.reader();

        let mut message_size = [0x0; 4];
        rdr.read_exact(&mut message_size).unwrap();
        debug!("Message size is {}", u32::from_be_bytes(message_size));

        let mut rdr_wrapper = deku::noseek::NoSeek::new(&mut rdr);

        let header = KafkaMessageHeaderV2::from_reader((&mut rdr_wrapper, 0)).unwrap();

        trace!("{:?}", header);

        // Because we know its a DescribeTopic we'll cheat and read it as such
        let (_, request) = FetchRequest::from_reader((&mut rdr_wrapper, 0)).unwrap();

        trace!("{request:?}");
    }
}
