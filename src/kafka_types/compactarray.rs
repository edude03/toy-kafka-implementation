use deku::{DekuRead, DekuReader, DekuWriter};

#[derive(Debug, PartialEq, DekuRead)]
pub struct CompactArray<T>
where
    T: for<'a> DekuReader<'a> + for<'a> DekuWriter,
{
    id: u8,
    value: T,
}

// impl<T> CompactArray<T> {}
