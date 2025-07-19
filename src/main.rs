#![allow(unused_imports)]
use std::{
    fmt::write,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
};

use zerocopy::{FromBytes, IntoBytes};
use zerocopy_derive::{AsBytes, FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout};

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
struct KafkaMessage {
    message_size: [u8; 4],
    request_api_key: [u8; 2],
    request_api_version: [u8; 2],
    correlation_id: u32,
}

#[derive(Debug, FromBytes, KnownLayout, Immutable, IntoBytes)]
struct KafkaReply {
    message_size: u32,
    correlation_id: u32,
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

                let mut buf = [0x0; std::mem::size_of::<KafkaMessage>()];
                stream.read_exact(&mut buf);

                println!("Decoding message");
                let km = KafkaMessage::ref_from_bytes(&buf).unwrap();

                println!("Got message {:?}", km);

                let kr = KafkaReply {
                    message_size: 0,
                    correlation_id: km.correlation_id,
                };

                let reply = km.as_bytes();

                println!("Sending reply");
                let _ = stream.write_all(&reply);
                println!("Flushing");
                stream.flush();
                println!("Done");
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
