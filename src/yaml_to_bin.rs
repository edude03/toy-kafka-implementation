/// This script reads 'kafka-cluster-metadata.yml', extracts the 'data' array of hex bytes, and writes them as raw binary to 'kafka-cluster-metadata.bin'.
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use tracing::debug;

fn main() {
    let input_path = "kafka-cluster-metadata.yml";
    let output_path = "kafka-cluster-metadata.bin";
    let file = File::open(input_path).expect("Failed to open input file");
    let reader = BufReader::new(file);
    let mut in_data = false;
    let mut bytes = Vec::new();

    for line in reader.lines() {
        let line = line.expect("Failed to read line");
        let trimmed = line.trim();
        if trimmed == "data:" {
            in_data = true;
            continue;
        }
        if in_data {
            // Stop if we hit a new top-level YAML key (not indented and not a list item)
            if !line.starts_with(' ') && !line.starts_with('-') && !trimmed.is_empty() {
                break;
            }
            // Skip comments and blank lines
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            // Extract the hex part: - 0x00 # comment
            if let Some(hex_start) = trimmed.find("0x") {
                let hex_end = trimmed[hex_start+2..]
                    .find(|c: char| !c.is_ascii_hexdigit())
                    .map(|i| hex_start+2+i)
                    .unwrap_or(trimmed.len());
                let hex_str = &trimmed[hex_start+2..hex_end];
                if hex_str.len() == 0 { continue; }
                // Parse as u8
                let byte = u8::from_str_radix(hex_str, 16).expect("Invalid hex byte");
                bytes.push(byte);
            }
        }
    }

    let mut out = File::create(output_path).expect("Failed to create output file");
    out.write_all(&bytes).expect("Failed to write binary file");
    debug!("Wrote {} bytes to {}", bytes.len(), output_path);
} 