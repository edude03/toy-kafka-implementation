use codecrafters_kafka::handlers;
use codecrafters_kafka::handlers::describe_api_versions::describe_api_versions;
use codecrafters_kafka::handlers::describe_topics_partitions::describe_topics_partitions;
use codecrafters_kafka::{ApiVersionRequestBody, DescribeTopicPartitionsResponseHeader};
use deku::{DekuContainerRead, DekuContainerWrite};
use tokio::io::BufWriter;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tracing::{debug, info, trace};
use tracing_subscriber;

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
pub const API_VERSION_REQUEST: u16 = 18; // V4, todo fill out with the rest of consts
pub const DESCRIBE_TOPIC_PARTITIONS: u16 = 75;
pub const FETCH: u16 = 1;

const HEADER_SIZE: u32 = size_of::<KafkaMessageHeader>() as u32 - 4;

// fn determine_eligible_leader_replicas(partition: RecordValue) -> Result<Vec<i32>, ()> {}

async fn handle_stream(mut stream: TcpStream) -> Result<(), ()> {
    debug!("accepted new connection");
    loop {
        let mut message_size = [0xFF; 4];
        debug!("Waiting for bytes");
        match stream.read_exact(&mut message_size).await {
            Ok(_) => {
                info!(
                    "Read {} bytes in successfully",
                    u32::from_be_bytes(message_size)
                )
            }
            Err(ref e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {
                debug!("Connection closed by peer");
                break;
            }
            Err(e) => {
                debug!("Read error: {}", e);
                break;
            }
        }
        trace!("message size bytes are {:04x?}", message_size);
        let correct_message_size = u32::from_be_bytes(message_size);

        debug!("We have {} bytes to read", correct_message_size);
        let (read_half, mut write_half) = stream.split();

        let mut writer = BufWriter::new(&mut write_half);

        let mut buf = vec![];

        read_half
            .take(correct_message_size as u64)
            .read_to_end(&mut buf)
            .await
            .unwrap();

        debug!("Decoding message header");
        let ((buf, read), km) =
            codecrafters_kafka::KafkaMessageHeaderV2::from_bytes((&buf, 0)).unwrap();

        trace!("Got a KafkaMessage {:?}", km);

        match km.api_key {
            codecrafters_kafka::RequestType::Fetch => {
                debug!("Got a fetch request, decoding it");
                let (left, r) = handlers::fetch::FetchRequest::from_bytes((&buf, read))
                    .expect("Failed to decode fetch request");

                debug!("Left after parsing {left:?}");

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

                        debug!("message size is {message_size}");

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

                    trace!("{:?}{:?}", h_bytes.as_slice(), r);
                    let message_size = (h_bytes.len() + r.len()) as u32;
                    writer
                        .write_all(&message_size.to_be_bytes())
                        .await
                        .expect("Failed");
                    writer.write_all(h_bytes).await.expect("Failed");
                    writer.write_all(&r).await.expect("Failed");
                } else if let Err(e) = request {
                    debug!("Panic due to {e:?}");
                    panic!()
                }
            }
        };

        debug!("Flushing");
        if let Err(e) = writer.flush().await {
            debug!("Failed to flush: {:?}", e);
            break;
        }

        debug!("Done");
    }
    Ok(())
}

#[tokio::main]
async fn main() {
    tracing_subscriber::fmt::init();

    let listener = TcpListener::bind("127.0.0.1:9092").await.unwrap();

    loop {
        while let Ok((stream, socket)) = listener.accept().await {
            info!("Got connection from {}", socket);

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
    use tracing::{debug, trace};

    #[test]
    fn topic_request() {
        // let input =
        //     hex!("00000020004b00000000000700096b61666b612d636c69000204666f6f0000000064ff00");

        let input = hex!("00000031004b00000db4440d000c6b61666b612d746573746572000212756e6b6e6f776e2d746f7069632d71757a0000000001ff00");
        let mut rdr = input.reader();

        let mut message_size = [0x0; 4];
        rdr.read_exact(&mut message_size).unwrap();
        debug!("Message size is {}", u32::from_be_bytes(message_size));

        let mut rdr_wrapper = deku::noseek::NoSeek::new(&mut rdr);

        let header =
            codecrafters_kafka::KafkaMessageHeaderV2::from_reader((&mut rdr_wrapper, 0)).unwrap();

        trace!("{:?}", header);

        // Because we know its a DescribeTopic we'll cheat and read it as such
        let request =
            codecrafters_kafka::DescribeTopicPartitionsRequest::from_reader((&mut rdr_wrapper, 0))
                .unwrap();

        trace!("{:?}", request)
    }

    #[test]
    fn multiple_topics() {
        env_logger::init();
        let input = hex!("0000002d004b00006c449566000c6b61666b612d746573746572000404626172000462617a00047061780000000004ff00");
        let mut rdr = input.reader();

        let mut message_size = [0x0; 4];
        rdr.read_exact(&mut message_size).unwrap();
        debug!("Message size is {}", u32::from_be_bytes(message_size));

        let mut rdr_wrapper = deku::noseek::NoSeek::new(&mut rdr);

        let header =
            codecrafters_kafka::KafkaMessageHeaderV2::from_reader((&mut rdr_wrapper, 0)).unwrap();

        trace!("{:?}", header);

        // Because we know its a DescribeTopic we'll cheat and read it as such
        let request =
            codecrafters_kafka::DescribeTopicPartitionsRequest::from_reader((&mut rdr_wrapper, 0))
                .unwrap();

        trace!("{:?}", request)
    }
}
