#![allow(unused_imports)]
use std::{
    fmt::write,
    io::Write,
    net::{TcpListener, TcpStream},
};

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
                let reply = [
                    0x0, 0x0, 0x0, 0x0, // Header
                    0x0, 0x0, 0x0, 0x7,
                ];

                let _ = stream.write_all(&reply);
                stream.flush();
            }
            Err(e) => {
                println!("error: {}", e);
            }
        }
    }
}
