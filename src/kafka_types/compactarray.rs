use std::{
    cmp::{max, min},
    iter,
};

use deku::{ctx::Endian, no_std_io, writer::Writer, DekuError, DekuReader, DekuWriter};
use tracing::trace;

use crate::kafka_types::varint::{UnsignedVarInt, VarInt};

// TODO: Impl array methods like iter() to make it easier to work with
#[derive(Debug, PartialEq)]
pub struct CompactArray<T> {
    length: UnsignedVarInt,
    pub content: Vec<T>,
}

impl<'a, T> DekuReader<'a, Endian> for CompactArray<T>
where
    T: for<'b> DekuReader<'b, Endian>,
{
    fn from_reader_with_ctx<R: deku::no_std_io::Read + no_std_io::Seek>(
        reader: &mut deku::reader::Reader<R>,
        endian: deku::ctx::Endian,
    ) -> Result<Self, DekuError>
    where
        Self: Sized,
    {
        let length = <UnsignedVarInt as DekuReader<'_, _>>::from_reader_with_ctx(reader, ())?;
        trace!("Got a length of {length:?}");
        let limit = deku::ctx::Limit::new_count(length.0.saturating_sub(1) as usize);

        let content =
            <Vec<T> as DekuReader<'_, _>>::from_reader_with_ctx(reader, (limit, (endian)))?;

        Ok(CompactArray { length, content })
    }
}

impl<T> DekuWriter<Endian> for CompactArray<T>
where
    T: DekuWriter<Endian>,
{
    #[doc = " Write type to bytes"]
    fn to_writer<W: no_std_io::Write + no_std_io::Seek>(
        &self,
        writer: &mut Writer<W>,
        ctx: Endian,
    ) -> Result<(), DekuError> {
        let len = self.length.0.saturating_add(1);
        UnsignedVarInt(len).to_writer(writer, ctx)?;
        self.content.to_writer(writer, ctx)?;

        Ok(())
    }
}

impl<T> CompactArray<T> {
    pub fn new() -> Self {
        Self {
            length: UnsignedVarInt(0),
            content: vec![],
        }
    }
}

impl<T> Into<CompactArray<T>> for Vec<T> {
    fn into(self) -> CompactArray<T> {
        CompactArray {
            // TODO: Impl into for (unsigned)varint
            //length: self.len().into(),
            length: UnsignedVarInt(self.len() as u64),
            content: self,
        }
    }
}
