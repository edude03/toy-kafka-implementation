#![allow(unused_imports)]
use std::{
    fmt::write,
    io::{Read, Write},
    net::{TcpListener, TcpStream},
};

use zerocopy::{FromBytes, IntoBytes};
use zerocopy_derive::{AsBytes, FromBytes, FromZeros, Immutable, IntoBytes, KnownLayout};

#[derive(Debug, FromBytes, KnownLayout, Immutable)]
#[repr(C)]
struct KafkaMessage {
    message_size: u32, // [u8; 4],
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

                println!("Decoding message header");

                let km = KafkaMessage::read_from_io(&mut stream).unwrap();
                println!("Got message {:?}", km);

                let kr = KafkaReply {
                    message_size: 0,
                    correlation_id: km.correlation_id,
                };

                let message_math = (km.message_size - 4) as u8;
                println!("Message size is {}", message_math);

                let mut body = [0x0, message_math];

                stream.read_exact(&mut body);

                let reply = kr.as_bytes();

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
