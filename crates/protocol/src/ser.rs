use crate::{FrameError, MAX_HEADER_BYTES, buffer};
use serde::ser::{self, Impossible, Serialize};
use std::io;

pub fn encoded_len(message: &impl Serialize) -> io::Result<usize> {
    let mut serializer = Serializer {
        output: None,
        used: 0,
        error: false,
    };
    message
        .serialize(&mut serializer)
        .map_err(io::Error::other)?;
    Ok(serializer.used)
}

pub fn encode(message: &impl Serialize) -> io::Result<Vec<u8>> {
    let mut bytes = buffer(encoded_len(message)?)?;
    message
        .serialize(&mut Serializer {
            output: Some(&mut bytes),
            used: 0,
            error: false,
        })
        .map_err(io::Error::other)?;
    Ok(bytes)
}

struct Serializer<'a> {
    output: Option<&'a mut [u8]>,
    used: usize,
    error: bool,
}

impl Serializer<'_> {
    fn write(&mut self, bytes: &[u8]) -> Result<(), FrameError> {
        let end = self
            .used
            .checked_add(bytes.len())
            .ok_or(FrameError::TooLarge)?;
        if let Some(output) = &mut self.output {
            output
                .get_mut(self.used..end)
                .ok_or(FrameError::TooLarge)?
                .copy_from_slice(bytes);
        }
        self.used = end;
        Ok(())
    }
    fn bulk(&mut self, bytes: &[u8]) -> Result<(), FrameError> {
        self.write(format!("${}\r\n", bytes.len()).as_bytes())?;
        self.write(bytes)?;
        self.write(b"\r\n")
    }
    fn command(&mut self, name: &str, fields: usize) -> Result<(), FrameError> {
        self.write(format!("*{}\r\n", fields + 1).as_bytes())?;
        self.bulk(name.as_bytes())
    }
}

macro_rules! unsupported {
    ($($method:ident($($arg:ident: $ty:ty),*) -> $result:ty;)*) => {
        $(fn $method(self, $($arg: $ty),*) -> Result<$result, FrameError> { Err(FrameError::Invalid) })*
    };
}

impl<'a, 'b> ser::Serializer for &'a mut Serializer<'b> {
    type Ok = ();
    type Error = FrameError;
    type SerializeTupleVariant = Self;
    type SerializeSeq = Impossible<(), FrameError>;
    type SerializeTuple = Impossible<(), FrameError>;
    type SerializeTupleStruct = Impossible<(), FrameError>;
    type SerializeMap = Impossible<(), FrameError>;
    type SerializeStruct = Impossible<(), FrameError>;
    type SerializeStructVariant = Impossible<(), FrameError>;

    fn serialize_unit_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
    ) -> Result<(), FrameError> {
        self.write(b"+")?;
        self.write(variant.as_bytes())?;
        self.write(b"\r\n")
    }
    fn serialize_newtype_variant<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        value: &T,
    ) -> Result<(), FrameError> {
        match variant {
            "VALUE" => {}
            "ERROR" => self.error = true,
            _ => self.command(variant, 1)?,
        }
        value.serialize(self)
    }
    fn serialize_tuple_variant(
        self,
        _: &'static str,
        _: u32,
        variant: &'static str,
        len: usize,
    ) -> Result<Self, FrameError> {
        self.command(variant, len)?;
        Ok(self)
    }
    fn serialize_bytes(self, bytes: &[u8]) -> Result<(), FrameError> {
        self.bulk(bytes)
    }
    fn serialize_str(self, text: &str) -> Result<(), FrameError> {
        if !self.error {
            return self.bulk(text.as_bytes());
        }
        if text.len() > MAX_HEADER_BYTES - 3 || text.contains(['\r', '\n']) {
            return Err(FrameError::Invalid);
        }
        self.write(b"-")?;
        self.write(text.as_bytes())?;
        self.write(b"\r\n")
    }
    fn serialize_none(self) -> Result<(), FrameError> {
        self.write(b"$-1\r\n")
    }
    fn serialize_some<T: ?Sized + Serialize>(self, value: &T) -> Result<(), FrameError> {
        value.serialize(self)
    }
    fn serialize_newtype_struct<T: ?Sized + Serialize>(
        self,
        _: &'static str,
        _: &T,
    ) -> Result<(), FrameError> {
        Err(FrameError::Invalid)
    }

    unsupported! {
        serialize_bool(_v: bool) -> ();
        serialize_i8(_v: i8) -> ();
        serialize_i16(_v: i16) -> ();
        serialize_i32(_v: i32) -> ();
        serialize_i64(_v: i64) -> ();
        serialize_u8(_v: u8) -> ();
        serialize_u16(_v: u16) -> ();
        serialize_u32(_v: u32) -> ();
        serialize_u64(_v: u64) -> ();
        serialize_f32(_v: f32) -> ();
        serialize_f64(_v: f64) -> ();
        serialize_char(_v: char) -> ();
        serialize_unit() -> ();
        serialize_unit_struct(_name: &'static str) -> ();
        serialize_seq(_len: Option<usize>) -> Self::SerializeSeq;
        serialize_tuple(_len: usize) -> Self::SerializeTuple;
        serialize_tuple_struct(_name: &'static str, _len: usize) -> Self::SerializeTupleStruct;
        serialize_map(_len: Option<usize>) -> Self::SerializeMap;
        serialize_struct(_name: &'static str, _len: usize) -> Self::SerializeStruct;
        serialize_struct_variant(_name: &'static str, _index: u32, _variant: &'static str, _len: usize) -> Self::SerializeStructVariant;
    }
}

impl ser::SerializeTupleVariant for &mut Serializer<'_> {
    type Ok = ();
    type Error = FrameError;
    fn serialize_field<T: ?Sized + Serialize>(&mut self, value: &T) -> Result<(), FrameError> {
        value.serialize(&mut **self)
    }
    fn end(self) -> Result<(), FrameError> {
        Ok(())
    }
}
