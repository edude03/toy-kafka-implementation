use deku::{
    ctx::Endian, no_std_io, prelude::DekuReader, reader::Reader, DekuContainerRead, DekuError,
    DekuWriter,
};
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct UnsignedVarInt(pub u64);

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct VarInt(pub i64);

fn zigzag_decode(n: u64) -> i64 {
    ((n >> 1) as i64) ^ (-((n & 1) as i64))
}

fn zigzag_encode(n: i64) -> u64 {
    ((n << 1) ^ (n >> 63)) as u64
}

impl<'a> DekuReader<'a, ()> for UnsignedVarInt {
    fn from_reader_with_ctx<R: no_std_io::Read + no_std_io::Seek>(
        reader: &mut Reader<R>,
        _: (),
    ) -> Result<Self, DekuError>
    where
        Self: Sized,
    {
        let mut value: u64 = 0;
        let mut shift = 0;
        loop {
            let mut byte = [0u8; 1];

            // Trying a hack
            if byte == [0xff] {
                value = 0;
                break;
            }

            reader.read_bytes(1, &mut byte, deku::ctx::Order::Lsb0)?;
            value |= (byte[0] as u64) << shift;
            shift += 7;
            if shift >= 64 {
                return Err(DekuError::Parse(std::borrow::Cow::Borrowed(
                    "VarInt too large",
                )));
            }
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        Ok(UnsignedVarInt(value))
    }
}

impl Into<VarInt> for UnsignedVarInt {
    fn into(self) -> VarInt {
        VarInt(zigzag_decode(self.0))
    }
}

impl Into<UnsignedVarInt> for VarInt {
    fn into(self) -> UnsignedVarInt {
        UnsignedVarInt(zigzag_encode(self.0))
    }
}

impl<'a> DekuReader<'a, deku::ctx::Endian> for VarInt {
    fn from_reader_with_ctx<R: no_std_io::Read + no_std_io::Seek>(
        reader: &mut Reader<R>,
        ctx: deku::ctx::Endian,
    ) -> Result<Self, DekuError>
    where
        Self: Sized,
    {
        let val = UnsignedVarInt::from_reader_with_ctx(reader, ())?;
        Ok(val.into())
    }
}

impl<'a> DekuWriter<deku::ctx::Endian> for VarInt {
    #[doc = " Write type to bytes"]
    fn to_writer<W: no_std_io::Write + no_std_io::Seek>(
        &self,
        writer: &mut deku::writer::Writer<W>,
        ctx: deku::ctx::Endian,
    ) -> Result<(), DekuError> {
        // Sorry ownership system, I'm not doing this as zero copy anyway
        let val = UnsignedVarInt(zigzag_encode(self.0));
        val.to_writer(writer, ctx)?;
        Ok(())
    }
}

impl<'a> DekuWriter<deku::ctx::Endian> for UnsignedVarInt {
    #[doc = " Write type to bytes"]
    fn to_writer<W: no_std_io::Write + no_std_io::Seek>(
        &self,
        writer: &mut deku::writer::Writer<W>,
        _ctx: deku::ctx::Endian,
    ) -> Result<(), DekuError> {
        let mut value = self.0;
        loop {
            let mut byte = (value & 0x7F) as u8;
            value >>= 7;
            if value != 0 {
                byte |= 0x80;
            }

            // Calling this in a loop seems sketch, but should be a max of 4 times anyway.
            writer.write_bytes(&[byte])?;
            if value == 0 {
                break;
            }
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct VarIntCtx(pub i64);

impl<'a> DekuReader<'a, Endian> for VarIntCtx {
    fn from_reader_with_ctx<R: no_std_io::Read + no_std_io::Seek>(
        reader: &mut Reader<R>,
        ctx: Endian,
    ) -> Result<Self, DekuError>
    where
        Self: Sized,
    {
        let mut value: u64 = 0;
        let mut shift = 0;
        loop {
            let mut byte = [0u8; 1];
            reader.read_bytes(1, &mut byte, deku::ctx::Order::Lsb0)?;
            value |= (byte[0] as u64) << shift;
            shift += 7;
            if shift >= 64 {
                return Err(DekuError::Parse(std::borrow::Cow::Borrowed(
                    "VarInt too large",
                )));
            }
            if byte[0] & 0x80 == 0 {
                break;
            }
        }
        Ok(VarIntCtx(zigzag_decode(value)))
    }
}

#[cfg(test)]
mod tests {
    use deku::DekuContainerRead;

    use super::*;

    #[derive(Debug, PartialEq, Eq, Clone, Copy, deku::DekuRead)]
    #[deku(endian = "big")]
    struct TestStruct {
        version: u8,
        length: VarInt,
        data: u32,
    }

    #[test]
    fn test_varint_decode() {
        env_logger::init();
        let data = [
            0x01, 0x90, 0x01, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E,
            0x0F, 0x10,
        ];
        let ((remaining, _), decoded) = TestStruct::from_bytes((&data, 0)).unwrap();
        assert_eq!(remaining, &[]);
    }
}
