use codecrafters_kafka::cluster_metadata::{dumb_find_topic_metadata_by_name, RecordValue};
use codecrafters_kafka::kafka_types::compactstring::CompactString;
use codecrafters_kafka::kafka_types::uuid::UUID;
use codecrafters_kafka::{
    handlers, ApiVersionItem, ApiVersionReplySuccess, BrokerIdArray,
    DescribeTopicPartitionsRequest, DescribeTopicPartitionsResponseBody,
    DescribeTopicPartitionsV0TopicArray, DescribeTopicPartitionsV0TopicArrayItem,
    PartitionResponse, UNKNOWN_TOPIC_OR_PARTITION,
};
use codecrafters_kafka::{ApiVersionRequestBody, DescribeTopicPartitionsResponseHeader};
use deku::{DekuContainerRead, DekuContainerWrite};
use futures::{stream, StreamExt};
use std::ops::Add;
use tokio::io::BufWriter;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

// TODO: Refactor to use Deku consistently
use zerocopy::big_endian::*;
use zerocopy::IntoBytes;
use zerocopy_derive::{FromBytes, Immutable, IntoBytes, KnownLayout};
#[derive(Debug, FromBytes, KnownLayout, Immutable)]
#[repr(C)]
struct KafkaMessage {
    request_api_key: U16,
    request_api_version: U16,
    correlation_id: I32,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
#[repr(C)]
struct KafkaMessageHeader {
    message_size: U32,
    correlation_id: I32,
    error_code: U16,
}

// Should be able to reuse these in the deku variants
const API_VERSION_REQUEST: u16 = 18; // V4, todo fill out with the rest of consts
const DESCRIBE_TOPIC_PARTITIONS: u16 = 75;
const FETCH: u16 = 1;

const HEADER_SIZE: u32 = size_of::<KafkaMessageHeader>() as u32 - 4;

fn describe_api_versions(api_request_version: &u16) -> Result<Vec<u8>, u8> {
    match api_request_version {
        4 => {
            let items = vec![
                ApiVersionItem {
                    api_key: API_VERSION_REQUEST,
                    min_version: 0 as u16,
                    max_version: 4 as u16,
                    tag_buffer: 0,
                },
                ApiVersionItem {
                    api_key: DESCRIBE_TOPIC_PARTITIONS,
                    min_version: 0 as u16,
                    max_version: 4 as u16,
                    tag_buffer: 0,
                },
                ApiVersionItem {
                    api_key: FETCH,
                    min_version: 0,
                    max_version: 16,
                    tag_buffer: 0,
                },
            ];

            let item_count: u8 = items.len().try_into().unwrap();
            let item_count = item_count.add(1);

            let r = ApiVersionReplySuccess {
                items: items,
                array_length: item_count,
                throttle_time: 0,
                tag_buffer: 0,
            };

            let out: Vec<u8> = r.try_into().unwrap();
            Ok(out)
        }
        _ => Err(35),
    }
}

// fn determine_eligible_leader_replicas(partition: RecordValue) -> Result<Vec<i32>, ()> {}

// We essentially need a map of Topic Name => (TopicRecord, PartitionRecords)

async fn describe_topics_partitions(r: DescribeTopicPartitionsRequest) -> Result<Vec<u8>, u8> {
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

            for (count, r) in rb.records.iter().enumerate() {
                let out = match &r.value {
                    RecordValue::TopicRecord {
                        version,
                        topic_name,
                        topic_id: in_topic,
                        tagged_field_count,
                    } => {
                        topic_id = in_topic.clone();

                        None
                    }
                    RecordValue::PartitionRecord {
                        version,
                        partition_id,
                        topic_id,
                        replica_length,
                        replicas,
                        in_sync_replica_length,
                        in_sync_replicas,
                        removing_replica_length,
                        removing_replicas,
                        adding_replica_length,
                        adding_replicas,
                        leader_id,
                        leader_epoch,
                        partition_epoch,
                        dictionary_length,
                        dictionary,
                        tagged_field_count,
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
            println!("Error processing topic {t:?}");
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

async fn handle_stream(mut stream: TcpStream) -> Result<(), ()> {
    println!("accepted new connection");
    loop {
        let mut message_size = [0xFF; 4];
        println!("Waiting for bytes");
        match stream.read_exact(&mut message_size).await {
            Ok(_) => {
                println!("Gottem")
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                println!("Connection closed by peer");
                break;
            }
            Err(e) => {
                println!("Read error: {}", e);
                break;
            }
        }
        println!("message size bytes are {:04x?}", message_size);
        let correct_message_size = u32::from_be_bytes(message_size);

        println!("We have {} bytes to read", correct_message_size);
        let (read_half, mut write_half) = stream.split();

        let mut writer = BufWriter::new(&mut write_half);

        let mut buf = vec![];

        read_half
            .take(correct_message_size as u64)
            .read_to_end(&mut buf)
            .await
            .unwrap();

        println!("Decoding message header");
        let ((buf, read), km) =
            codecrafters_kafka::KafkaMessageHeaderV2::from_bytes((&buf, 0)).unwrap();

        println!("Got a KafkaMessage {:?}", km);

        match km.api_key {
            codecrafters_kafka::RequestType::Fetch => {
                println!("Got a fetch request, decoding it");
                let (left, r) = handlers::fetch::FetchRequest::from_bytes((&buf, read))
                    .expect("Couldnt decode fetch request");

                println!("Left after parsing {left:?}");

                match handlers::fetch::handle_fetch(r).await {
                    Ok(b) => {
                        let cor_id = I32::from(km.correlation_id);

                        let mut out = vec![];
                        let mut buf = BufWriter::new(&mut out);
                        let tag_buf = [0u8; 1];

                        buf.write_all(cor_id.as_bytes()).await.unwrap();
                        buf.write_all(&tag_buf).await.unwrap();
                        buf.write_all(&b).await.unwrap();
                        buf.flush().await.unwrap();

                        let message_size: u32 = out.len() as u32;

                        println!("message size is {message_size}");

                        writer
                            .write_all(U32::from(message_size).as_bytes())
                            .await
                            .unwrap();
                        writer.write_all(&out).await.unwrap();
                    }
                    Err(_) => {
                        panic!("dunno")
                    }
                }
            }
            codecrafters_kafka::RequestType::ApiVersions => {
                // If we have a v4 request we need to read the body as well
                let _request_body = ApiVersionRequestBody::from_bytes((&buf, read)).expect("dunno");
                let _header = match describe_api_versions(&km.api_version) {
                    Ok(bytes) => {
                        let h = KafkaMessageHeader {
                            message_size: U32::from(HEADER_SIZE + (bytes.len() as u32)),
                            correlation_id: km.correlation_id.into(),
                            error_code: 0.into(),
                        };

                        writer
                            .write_all(h.as_bytes())
                            .await
                            .expect("Failed to write body");

                        writer
                            .write_all(&bytes)
                            .await
                            .expect("Failed to write body");
                    }
                    Err(error_code) => {
                        let h = KafkaMessageHeader {
                            message_size: HEADER_SIZE.into(),
                            correlation_id: km.correlation_id.into(),
                            error_code: U16::from(error_code as u16),
                        };

                        writer
                            .write_all(h.as_bytes())
                            .await
                            .expect("Failed to write header");
                    }
                };
            }
            codecrafters_kafka::RequestType::DescribeTopicPartitions => {
                let request =
                    codecrafters_kafka::DescribeTopicPartitionsRequest::from_bytes((&buf, read));

                if let Ok((_, r)) = request {
                    let r = describe_topics_partitions(r).await.unwrap();

                    let h = DescribeTopicPartitionsResponseHeader {
                        correlation_id: km.correlation_id,
                        _tag_buffer: 0,
                    };

                    let h_bytes = &h.to_bytes().unwrap();

                    println!("{:?}{:?}", h_bytes.as_slice(), r);
                    let message_size = (h_bytes.len() + r.len()) as u32;
                    writer
                        .write_all(&message_size.to_be_bytes())
                        .await
                        .expect("Failed");
                    writer.write_all(h_bytes).await.expect("Failed");
                    writer.write_all(&r).await.expect("Failed");
                } else if let Err(e) = request {
                    println!("Panic due to {e:?}");
                    panic!()
                }
            }
        };

        println!("Flushing");
        if let Err(e) = writer.flush().await {
            println!("Failed to flush: {:?}", e);
            break;
        }

        println!("Done");
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    env_logger::init();
    let listener = TcpListener::bind("127.0.0.1:9092").await.unwrap();

    loop {
        while let Ok((stream, socket)) = listener.accept().await {
            println!("Got connection from {}", socket);

            tokio::spawn(async move {
                handle_stream(stream).await.unwrap();
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use bytes::Buf;
    use deku::DekuContainerRead;
    use hexlit::hex;

    #[test]
    fn topic_request() {
        // let input =
        //     hex!("00000020004b00000000000700096b61666b612d636c69000204666f6f0000000064ff00");

        let input = hex!("00000031004b00000db4440d000c6b61666b612d746573746572000212756e6b6e6f776e2d746f7069632d71757a0000000001ff00");
        let mut rdr = input.reader();

        let mut message_size = [0x0; 4];
        rdr.read_exact(&mut message_size).unwrap();
        println!("Message size is {}", u32::from_be_bytes(message_size));

        let mut rdr_wrapper = deku::noseek::NoSeek::new(&mut rdr);

        let header =
            codecrafters_kafka::KafkaMessageHeaderV2::from_reader((&mut rdr_wrapper, 0)).unwrap();

        println!("{:?}", header);

        // Because we know its a DescribeTopic we'll cheat and read it as such
        let request =
            codecrafters_kafka::DescribeTopicPartitionsRequest::from_reader((&mut rdr_wrapper, 0))
                .unwrap();

        println!("{:?}", request)
    }

    #[test]
    fn multiple_topics() {
        env_logger::init();
        let input = hex!("0000002d004b00006c449566000c6b61666b612d746573746572000404626172000462617a00047061780000000004ff00");
        let mut rdr = input.reader();

        let mut message_size = [0x0; 4];
        rdr.read_exact(&mut message_size).unwrap();
        println!("Message size is {}", u32::from_be_bytes(message_size));

        let mut rdr_wrapper = deku::noseek::NoSeek::new(&mut rdr);

        let header =
            codecrafters_kafka::KafkaMessageHeaderV2::from_reader((&mut rdr_wrapper, 0)).unwrap();

        println!("{:?}", header);

        // Because we know its a DescribeTopic we'll cheat and read it as such
        let request =
            codecrafters_kafka::DescribeTopicPartitionsRequest::from_reader((&mut rdr_wrapper, 0))
                .unwrap();

        println!("{:?}", request)
    }
}
