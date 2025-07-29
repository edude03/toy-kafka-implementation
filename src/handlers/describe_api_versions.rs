use crate::handlers::constants::{API_VERSION_REQUEST, DESCRIBE_TOPIC_PARTITIONS, FETCH};
use crate::{ApiVersionItem, ApiVersionReplySuccess};
use std::ops::Add;

pub fn describe_api_versions(api_request_version: &u16) -> Result<Vec<u8>, u8> {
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
