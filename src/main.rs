#![allow(unused_imports)]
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
    message_size: U32, // [u8; 4],
    request_api_key: U16,
    request_api_version: U16,
    correlation_id: U32,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
struct KafkaReply {
    message_size: u32,
    correlation_id: u32,
}

#[derive(Debug, KnownLayout, IntoBytes, Immutable)]
#[repr(C)]
struct ApiVersionItem {
    api_key: U16,
    min_version: U16,
    max_version: U16,
}

#[derive(Debug, KnownLayout, Immutable, IntoBytes)]
#[repr(C)]
struct ApiVersionReply {
    array_length: u8,              // TODO, derive this as part of some serialize method
    api_version_1: ApiVersionItem, // TODO, should be an array of ArrayItem
    throttle_time: U32,            // TODO, should be part of serializer
    tag_buffer: u8,
}

#[repr(u16)]
enum KafkaRequestType {
    ApiVersion = 18,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
#[repr(C)]
struct KafkaMessageHeader {
    message_size: U32,
    correlation_id: U32,
    error_code: U16,
}

const ApiVersionRequest: u16 = 18; // V4, todo fill out with the rest of consts

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment this block to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:9092").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                println!("accepted new connection");

                println!("Decoding message header");

                let km = KafkaMessage::read_from_io(&mut stream).unwrap();
                println!("Got message {:?}", km);

                let mut body = Vec::<u8>::with_capacity(km.message_size.get() as usize);
                stream.read_exact(&mut body);

                let kr = match km.request_api_key.get() {
                    ApiVersionRequest => ApiVersionReply {
                        array_length: 1 + 1, // It's 1 indexed, 0 = null, 1 = empty TODO: Handle in serialize
                        api_version_1: ApiVersionItem {
                            api_key: 4.into(),
                            min_version: U16::from(0),
                            max_version: U16::from(4),
                        },
                        throttle_time: 255.into(),
                        tag_buffer: 128.into(),
                    },
                    _ => panic!(),
                };

                let header = KafkaMessageHeader {
                    // This is definitely a hack
                    message_size: (size_of::<ApiVersionReply>() as u32
                        + size_of::<KafkaMessageHeader>() as u32
                        - 4)
                    .into(),
                    correlation_id: km.correlation_id,
                    error_code: 0.into(),
                };

                println!("{:?}", header);
                println!("{:?}", kr);
                println!("{:#04X?}", kr.as_bytes());

                let mut writer = BufWriter::new(stream);

                println!("Sending reply");
                writer.write_all(header.as_bytes()).unwrap();
                println!("Flushing");
                let out = writer.write_all(kr.as_bytes()).unwrap();
                println!("Flushing");
                writer.flush().unwrap();
                // stream.shutdown(std::net::Shutdown::Both).unwrap();
                println!("Done");
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
