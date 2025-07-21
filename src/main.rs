#![allow(unused_imports)]
use codecrafters_kafka::{ApiVersionItem, ApiVersionReplySuccess};
use hexlit::hex;
use std::{
    fmt::write,
    io::{BufWriter, Read, Write},
    net::{TcpListener, TcpStream},
};
use zerocopy::big_endian::*;
use zerocopy::{FromBytes, IntoBytes};
use zerocopy_derive::{AsBytes, FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout};
#[derive(Debug, FromBytes, KnownLayout, Immutable)]
#[repr(C)]
struct KafkaMessage {
    request_api_key: U16,
    request_api_version: U16,
    correlation_id: U32,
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
    correlation_id: U32,
    error_code: U16,
}

#[derive(IntoBytes)]
#[repr(C, packed)]
struct Foo {
    message_size: u8,
    body: [u8],
}

const API_VERSION_REQUEST: u16 = 18; // V4, todo fill out with the rest of consts
const DESCRIBE_TOPIC_PARTITIONS: u16 = 75;
const HEADER_SIZE: u32 = size_of::<KafkaMessageHeader>() as u32 - 4;

fn describe_api_versions(api_request_version: &u16) -> Result<Vec<u8>, u8> {
    match api_request_version {
        4 => {
            let r = ApiVersionReplySuccess {
                items: vec![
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
                ],
                array_length: 3,
                throttle_time: 0,
                tag_buffer: 0,
            };

            let out: Vec<u8> = r.try_into().unwrap();
            Ok(out)
        }
        _ => Err(35),
    }
}

// fn describe_topics_partitions() -> Result<Vec<u8>, u8> {}

async fn handle_stream(mut stream: TcpStream) -> Result<(), ()> {
    stream.set_read_timeout(None).unwrap();
    stream.set_nonblocking(false).unwrap();
    println!("accepted new connection");
    loop {
        let mut message_size = [0xFF; 4];
        // Try to read the message size. If the stream is closed, read_exact will return an error.
        match stream.read_exact(&mut message_size) {
            Ok(_) => {}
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

        println!("Decoding message header");
        let km = match KafkaMessage::read_from_io(&mut stream) {
            Ok(km) => km,
            Err(e) => {
                println!("Failed to read KafkaMessage: {:?}", e);
                break;
            }
        };

        // Quick math how much data there is - how much we read
        let left = correct_message_size - size_of::<KafkaMessage>() as u32;

        let mut body = Vec::<u8>::with_capacity(left as usize);
        let rf = std::io::Read::by_ref(&mut stream);
        if let Err(e) = rf.take(left.into()).read_to_end(&mut body) {
            println!("Failed to read body: {:?}", e);
            break;
        }
        println!("body is {:04x?}", body);

        println!("Got a KafkaMessage {:?}", km);

        let message_bytes: Result<Vec<u8>, u8> = match km.request_api_key.get() {
            API_VERSION_REQUEST => describe_api_versions(&km.request_api_version.get()),
            // DESCRIBE_TOPIC_PARTITIONS => describe_topics_partitions(),
            _ => Err(35),
        };

        let header = match &message_bytes {
            Ok(bytes) => KafkaMessageHeader {
                message_size: U32::from(HEADER_SIZE + (bytes.len() as u32)),
                correlation_id: km.correlation_id,
                error_code: 0.into(),
            },
            Err(error_code) => KafkaMessageHeader {
                message_size: HEADER_SIZE.into(),
                correlation_id: km.correlation_id,
                error_code: U16::from(*error_code as u16),
            },
        };

        println!("{:?}", header);

        println!("Sending reply");
        let mut writer = BufWriter::new(&stream);
        if let Err(e) = writer.write_all(header.as_bytes()) {
            println!("Failed to write header: {:?}", e);
            break;
        }

        if let Ok(message_bytes) = message_bytes {
            if let Err(e) = writer.write(&message_bytes) {
                println!("Failed to write message bytes: {:?}", e);
                break;
            }
        }

        println!("Flushing");
        if let Err(e) = writer.flush() {
            println!("Failed to flush: {:?}", e);
            break;
        }

        println!("Done");
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment this block to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:9092").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                let out = tokio::spawn(async move {
                    handle_stream(stream).await.expect("Who knows?");
                });
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
