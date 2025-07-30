use std::ops::Add;

use deku::DekuContainerWrite;
use tracing::debug;

use crate::{
    cluster_metadata::{dumb_find_topic_metadata_by_name, KafkaRecord, RecordValue},
    kafka_types::uuid::UUID,
    BrokerIdArray, DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponseBody,
    DescribeTopicPartitionsV0TopicArray, DescribeTopicPartitionsV0TopicArrayItem,
    PartitionResponse, UNKNOWN_TOPIC_OR_PARTITION,
};

pub async fn describe_topics_partitions(r: DescribeTopicPartitionsRequest) -> Result<Vec<u8>, u8> {
    // for each topic_id in the input, map it to a response, error response if it can't be found, otherwise into<Response> otherwise
    let cs = r.topics.topics;

    // TODO: Revert this to a stream once I get the refs right
    let mut topics: Vec<DescribeTopicPartitionsV0TopicArrayItem> = vec![];

    for t in cs {
        let recordbatch = dumb_find_topic_metadata_by_name(&t.name).await.unwrap();

        let mut partition_resps = vec![];

        let res = if let Some(rb) = recordbatch {
            // Hella hacks
            let mut partition_count = 0;
            let mut topic_id = UUID([0x0u8; 16]);

            for r in rb.records.into_iter() {
                // TODO: refactor the code to have the cluster metadata return kafkarecords instead of generic records
                // So the cast isn't required
                let kr = KafkaRecord::try_from(r.value).unwrap();

                let out = match &kr.value {
                    RecordValue::TopicRecord {
                        version: _,
                        topic_name,
                        topic_id: in_topic,
                        tagged_field_count,
                    } => {
                        topic_id = in_topic.clone();

                        None
                    }
                    RecordValue::PartitionRecord {
                        version: _,
                        partition_id: _,
                        topic_id: _,
                        replica_length: _,
                        replicas: _,
                        in_sync_replica_length: _,
                        in_sync_replicas: _,
                        removing_replica_length: _,
                        removing_replicas: _,
                        adding_replica_length: _,
                        adding_replicas: _,
                        leader_id,
                        leader_epoch,
                        partition_epoch: _,
                        dictionary_length: _,
                        dictionary: _,
                        tagged_field_count: _,
                    } => Some(PartitionResponse {
                        error_code: 0,
                        partition_index: {
                            let cur = partition_count;
                            partition_count = partition_count.add(1);
                            cur
                        },
                        leader_id: *leader_id,
                        leader_epoch: *leader_epoch,
                        replica_nodes: BrokerIdArray::new(vec![]),
                        is_r_nodes: BrokerIdArray::new(vec![]),
                        eligible_leader_replicas: BrokerIdArray::new(
                            vec![leader_id.to_owned()].into(),
                        ),
                        last_known_elr: BrokerIdArray::new(vec![]),
                        offline_replicas: BrokerIdArray::new(vec![9]),
                        tag_buffer: 0,
                    }),
                    _ => None,
                };

                if let Some(r) = out {
                    partition_resps.push(r);
                }
            }

            DescribeTopicPartitionsV0TopicArrayItem {
                error_code: 0,
                topic_name: t.name,
                topic_id,
                is_internal: false, // need to get this from topic record
                partitions: partition_resps.into(),
                operations: 0, // u32::from_be_bytes([0x00, 0x00, 0x0d, 0xf8]),
                _tag_buffer: 0,
            }
        } else {
            debug!("Error processing topic {t:?}");
            DescribeTopicPartitionsV0TopicArrayItem {
                error_code: UNKNOWN_TOPIC_OR_PARTITION,
                topic_name: t.name,
                topic_id: UUID([0x00; 16]),
                is_internal: false,
                partitions: vec![].into(),
                operations: 0, // u32::from_be_bytes([0x00, 0x00, 0x0d, 0xf8]),
                _tag_buffer: 0,
            }
        };

        topics.push(res);
    }

    let body = DescribeTopicPartitionsResponseBody {
        throttle_time: 0,
        topics: DescribeTopicPartitionsV0TopicArray {
            length: (topics.len() as u8) + 1, // Hate this
            topics: topics,
        },
        next_cursor: u32::from_be_bytes([0xff, 0x0, 0x0, 0x0]), //u32::from_be_bytes([0x2, 0x2, 0x2, 0x2]), //CompactString::new("test".into()), // is null :/
        _tag_buffer: 0,
    };

    body.to_bytes()
        .map_err(|_| UNKNOWN_TOPIC_OR_PARTITION as u8)
}
