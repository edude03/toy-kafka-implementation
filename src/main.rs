#![allow(unused_imports)]
use std::{
    fmt::write,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
};
use zerocopy::big_endian::*;
use zerocopy::{FromBytes, IntoBytes};
use zerocopy_derive::{AsBytes, FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout};

#[derive(Debug, FromBytes, KnownLayout, Immutable)]
#[repr(C)]
struct KafkaMessage {
    message_size: U32, // [u8; 4],
    request_api_key: [u8; 2],
    request_api_version: [u8; 2],
    correlation_id: U32,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
struct KafkaReply {
    message_size: u32,
    correlation_id: u32,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
struct ApiVersionReply {
    message_size: U32,
    correlation_id: U32,
    error_code: U16,
}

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

                let kr = ApiVersionReply {
                    correlation_id: km.correlation_id,
                    message_size: 0.into(),
                    error_code: 35.into(),
                };

                let mut body = Vec::<u8>::with_capacity(km.message_size.get() as usize);

                stream.read_exact(&mut body);

                let reply = kr.as_bytes();

                println!("Sending reply");
                let _ = stream.write_all(&reply);
                println!("Flushing");
                stream.flush();
                stream.shutdown(std::net::Shutdown::Both).unwrap();
                println!("Done");
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
