#![allow(unused_imports)]
use codecrafters_kafka::{
    ApiVersionItem, ApiVersionReplySuccess, CompactString, DescribeTopicPartitionsRequest,
    DescribeTopicPartitionsResponseBody, DescribeTopicPartitionsV0TopicArray,
    DescribeTopicPartitionsV0TopicArrayItem,
};
use codecrafters_kafka::{ApiVersionRequestBody, DescribeTopicPartitionsResponseHeader};
use deku::DekuContainerWrite;
use deku::{DekuContainerRead, DekuWriter};
use hexlit::hex;
use std::fs::read;
use std::{
    fmt::write,
    io::{Read, Write},
    ops::Add,
};
use tokio::io::{AsyncBufRead, BufReader, BufWriter};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use zerocopy::big_endian::*;
use zerocopy::{FromBytes, IntoBytes};
use zerocopy_derive::{AsBytes, FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout};
#[derive(Debug, FromBytes, KnownLayout, Immutable)]
#[repr(C)]
struct KafkaMessage {
    request_api_key: U16,
    request_api_version: U16,
    correlation_id: I32,
}

// #[derive(KnownLayout, IntoBytes, Immutable)]
// #[repr(C, packed)]
// struct ApiVersionItem {
//     api_key: U16,
//     min_version: U16,
//     max_version: U16,
//     tag_buffer: u8,
// }

// #[derive(IntoBytes)]
// #[repr(C, packed)]
// struct ApiVersionReply {
//     array_length: u8, // TODO, derive this as part of some serialize method
//     items: [ApiVersionItem],
// }

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
#[repr(C)]
struct KafkaMessageHeader {
    message_size: U32,
    correlation_id: I32,
    error_code: U16,
}

const API_VERSION_REQUEST: u16 = 18; // V4, todo fill out with the rest of consts
const DESCRIBE_TOPIC_PARTITIONS: u16 = 75;
const HEADER_SIZE: u32 = size_of::<KafkaMessageHeader>() as u32 - 4;

// Errors
const UNKNOWN_TOPIC_OR_PARTITION: u16 = 3;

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

fn describe_topics_partitions(r: DescribeTopicPartitionsRequest) -> Result<Vec<u8>, u8> {
    let topics: Vec<DescribeTopicPartitionsV0TopicArrayItem> = r
        .topics
        .topics
        .iter()
        .map(|topic| DescribeTopicPartitionsV0TopicArrayItem {
            error_code: UNKNOWN_TOPIC_OR_PARTITION,
            topic_name: topic.clone(),
            topic_id: [0x00; 16],
            is_internal: false,
            partitions: 1,
            operations: u32::from_be_bytes([0x00, 0x00, 0x0d, 0xf8]),
            _tag_buffer: 0,
        })
        .collect();

    let body = DescribeTopicPartitionsResponseBody {
        throttle_time: 0,
        topics: DescribeTopicPartitionsV0TopicArray {
            length: (topics.len() as u8) + 1, // Hate this
            topics,
        },
        next_cursor: 255, // is null :/
        _tag_buffer: 0,
    };

    body.to_bytes()
        .map_err(|_| UNKNOWN_TOPIC_OR_PARTITION as u8)
}

async fn handle_stream(mut stream: TcpStream) -> Result<(), ()> {
    println!("accepted new connection");
    loop {
        let mut message_size = [0xFF; 4];
        // Try to read the message size. If the stream is closed, read_exact will return an error.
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
        let (mut read_half, mut write_half) = stream.split();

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
            codecrafters_kafka::RequestType::ApiVersions => {
                // If we have a v4 request we need to read the body as well
                let request_body = ApiVersionRequestBody::from_bytes((&buf, read)).expect("dunno");
                let header = match describe_api_versions(&km.api_version) {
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
                    let r = describe_topics_partitions(r).unwrap();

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
                } else {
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
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment this block to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:9092").await.unwrap();

    loop {
        for (stream, socket) in listener.accept().await {
            println!("Got connection from {}", socket);

            tokio::spawn(async move {
                handle_stream(stream).await.unwrap();
            });

            // match stream {
            //     Ok(mut stream) => {
            //         let out = tokio::spawn(async move {
            //             handle_stream(stream).await.expect("Who knows?");
            //         });
            //     }
            //     Err(e) => {
            //         println!("error: {}", e);
            //     }
            // }
        }
    }
}

#[cfg(test)]
mod tests {
    use bytes::Buf;
    use deku::DekuContainerRead;

    use super::*;

    #[test]
    fn topic_request() {
        let input =
            hex!("00000020004b00000000000700096b61666b612d636c69000204666f6f0000000064ff00");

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
}
