use deku::{DekuRead, DekuReader, DekuWriter};

#[derive(Debug, PartialEq, DekuRead)]
#[deku(endian = "endian", ctx = "endian: deku::ctx::Endian")]

pub struct CompactArray<T>
where
    T: for<'a> DekuReader<'a, deku::ctx::Endian> + for<'a> DekuWriter<deku::ctx::Endian>,
{
    length: u8,
    #[deku(count = "length")]
    value: Vec<T>,
}

impl<T> CompactArray<T>
where
    T: for<'a> DekuReader<'a, deku::ctx::Endian> + for<'a> DekuWriter<deku::ctx::Endian>,
{
    pub fn new(input: Vec<T>) -> Self {
        CompactArray {
            length: (input.len() as u8) + 1,
            value: input,
        }
    }
}
