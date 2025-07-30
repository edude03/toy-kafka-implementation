use deku::{DekuRead, DekuWrite};

#[derive(Debug, DekuWrite, DekuRead, PartialEq)]
#[deku(endian = "big", bit_order = "msb")]
pub struct AuthorizedOperations {
    #[deku(bits = 3)]
    pub _reserved: u8,
    #[deku(bits = 1)]
    pub read: u8,
    #[deku(bits = 1)]
    pub write: u8,
    #[deku(bits = 1)]
    pub create: u8,
    #[deku(bits = 1)]
    pub delete: u8,
    #[deku(bits = 1)]
    pub alter: u8,
    #[deku(bits = 1)]
    pub describe: u8,
    #[deku(bits = 1)]
    pub describe_configs: u8,
    #[deku(bits = 1)]
    pub alter_configs: u8,
    #[deku(bits = 21)]
    // first 3 bits are? then 8 bits of content, is 11 of 32
    pub padding: u32,
}

#[cfg(test)]
mod tests {
    use super::*;
    use deku::{DekuContainerRead, DekuContainerWrite};
    use tracing::trace;

    #[test]
    fn bitfield_test() {
        let input = [0x00, 0x00, 0x0d, 0xf8];

        trace!("{:b}", u32::from_be_bytes(input));

        let example = AuthorizedOperations {
            _reserved: 0,
            read: 1,
            write: 1,
            create: 1,
            delete: 1,
            alter: 1,
            describe: 0,
            describe_configs: 1,
            alter_configs: 1,
            padding: 0,
        };

        let bits = example.to_bits().unwrap();
        trace!("{}", bits);

        let (rest, val) = AuthorizedOperations::from_bytes((input.as_ref(), 0)).unwrap();

        trace!("{:?}", rest);
        assert_eq!(example, val);
    }
}
