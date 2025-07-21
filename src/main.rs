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

struct ApiVersionReplySuccessTrailer {
    throttle_time: U32, // TODO, should be part of serializer
    tag_buffer: u8,
}

// enum VersionReply {
//     Success { items: Vec<ApiVersionItem> },
//     Error { error_code: u8 },
// }

const ApiVersionRequest: u16 = 18; // V4, todo fill out with the rest of consts
const HEADER_SIZE: u32 = size_of::<KafkaMessageHeader>() as u32 - 4;

fn main() {
    // You can use print statements as follows for debugging, they'll be visible when running tests.
    println!("Logs from your program will appear here!");

    // Uncomment this block to pass the first stage
    //
    let listener = TcpListener::bind("127.0.0.1:9092").unwrap();

    for stream in listener.incoming() {
        match stream {
            Ok(mut stream) => {
                stream.set_read_timeout(None).unwrap();
                stream.set_nonblocking(false).unwrap();
                println!("accepted new connection");
                loop {
                    let mut message_size = [0xFF; 4];
                    // let r = std::io::Read::by_ref(&mut stream);
                    // r.take(4).read_to_end(&mut message_size).unwrap();
                    stream.read_exact(&mut message_size).unwrap();
                    println!("message size bytes are {:04x?}", message_size);
                    let correct_message_size =
                        u32::read_from_bytes(&message_size.as_slice()).unwrap();

                    println!("We have {} bytes to read", correct_message_size);

                    println!("Decoding message header");

                    let km = KafkaMessage::read_from_io(&mut stream).unwrap();

                    // Quick math how much data there is - how much we read
                    let left = correct_message_size - size_of::<KafkaMessage>() as u32;

                    let mut body = Vec::<u8>::with_capacity(left as usize);
                    let rf = std::io::Read::by_ref(&mut stream);
                    rf.take(left.into()).read_to_end(&mut body).unwrap();
                    println!("{:04x?}", body);

                    println!("Got a KafkaMessage {:?}", km);

                    let message_bytes: Result<Vec<u8>, u8> = match km.request_api_key.get() {
                        ApiVersionRequest if km.request_api_version == 4 => {
                            let r = ApiVersionReplySuccess {
                                items: vec![ApiVersionItem {
                                    api_key: 18 as u16,
                                    min_version: 0 as u16,
                                    max_version: 4 as u16,
                                    tag_buffer: 0,
                                }],
                                array_length: 2,
                                throttle_time: 0,
                                tag_buffer: 0,
                            };

                            let out: Vec<u8> = r.try_into().unwrap();
                            Ok(out)
                        }
                        ApiVersionRequest => Err(35),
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
                    // println!("{:?}", kr);
                    // println!("{:#04X?}", kr.as_bytes());

                    println!("Sending reply");
                    // header.write_to_io(&mut stream).unwrap();
                    let mut writer = BufWriter::new(&stream);
                    writer.write_all(header.as_bytes()).unwrap();

                    if let Ok(message_bytes) = message_bytes {
                        writer.write(&message_bytes).unwrap();
                    }

                    println!("Flushing");
                    writer.flush().unwrap();

                    // let res = stream.shutdown(std::net::Shutdown::Both);

                    // if let Err(e) = res {
                    //     println!("Failed to shutdown {:?}", e);
                    // }

                    println!("Done");
                }
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
