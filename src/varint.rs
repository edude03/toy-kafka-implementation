use deku::{ctx::Endian, no_std_io, prelude::DekuReader, reader::Reader, DekuContainerRead, DekuError};
#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct VarInt(pub i64);

fn zigzag_decode(n: u64) -> i64 {
    ((n >> 1) as i64) ^ (-((n & 1) as i64))
}

impl<'a> DekuReader<'a, ()> for VarInt {
    fn from_reader_with_ctx<R: no_std_io::Read + no_std_io::Seek>(reader: &mut Reader<R>, _: ()) -> Result<Self, DekuError> where Self: Sized {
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
        Ok(VarInt(zigzag_decode(value)))
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub struct VarIntCtx(pub i64);

impl<'a> DekuReader<'a, Endian> for VarIntCtx {
    fn from_reader_with_ctx<R: no_std_io::Read + no_std_io::Seek>(reader: &mut Reader<R>, ctx: Endian) -> Result<Self, DekuError> where Self: Sized {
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


// impl<'a> DekuContainerRead<'a> for VarInt {
//     fn from_reader<R: no_std_io::Read + no_std_io::Seek>(
//         input: (&'a mut R, usize),
//     ) -> Result<(usize, Self), DekuError>
//     where
//         Self: Sized {
//             let mut value: u64 = 0;
//             let mut shift = 0;
//             let mut bytes_read = 0;
//             loop {
//                 let mut byte = [0u8; 1];
//                 input.0.read_exact(&mut byte).unwrap();
//                 bytes_read += 1;
//                 value |= (byte[0] as u64) << shift;
//                 shift += 7;
//                 if shift >= 64 {
//                     return Err(DekuError::Parse(std::borrow::Cow::Borrowed(
//                         "VarInt too large",
//                     )));
//                 }
//                 if byte[0] & 0x80 == 0 {
//                     break;
//                 }
//             }
//             Ok((bytes_read, VarIntNoContext(zigzag_decode(value))))
//         }

//     /// Read bytes and construct type
//     /// * **input** - Input given as data and bit offset
//     ///
//     /// Returns the remaining bytes and bit offset after parsing in addition to Self.
//     fn from_bytes(input: (&'a [u8], usize)) -> Result<((&'a [u8], usize), Self), DekuError>
//     where
//         Self: Sized {
//             let mut value: u64 = 0;
//             let mut shift = 0;
//             let mut bytes_read = 0;
//             loop {
//                 let mut byte = [0u8; 1];
//                 byte[0] = input.0[input.1 + bytes_read];
//                 bytes_read += 1;
//                 value |= (byte[0] as u64) << shift;
//                 shift += 7;
//                 if shift >= 64 {
//                     return Err(DekuError::Parse(std::borrow::Cow::Borrowed(
//                         "VarInt too large",
//                     )));
//                 }
//                 if byte[0] & 0x80 == 0 {
//                     break;
//                 }
//             }
//             Ok(((input.0, input.1 + bytes_read), VarIntNoContext(zigzag_decode(value))))
//         }
// }
    


#[cfg(test)]
mod tests {
    use deku::DekuContainerRead;

    use super::*;

    #[derive(Debug, PartialEq, Eq, Clone, Copy, deku::DekuRead)]
    struct TestStruct {
        version: u8,
        length: VarInt,
        data: u32,
    }

    #[test]
    fn test_varint_decode() {
        env_logger::init();
        let data = [0x01, 0x90, 0x01, 0x04, 0x05, 0x06, 0x07, 0x08, 0x09, 0x0A, 0x0B, 0x0C, 0x0D, 0x0E, 0x0F, 0x10];
        let ((remaining, _), decoded) = TestStruct::from_bytes((&data, 0)).unwrap();
        assert_eq!(remaining, &[]);
        
    }
}