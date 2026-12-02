use crate::FrameError;
use serde::de::{self, DeserializeSeed, IntoDeserializer, Visitor};

pub(crate) struct Deserializer<'de> {
    pub bytes: &'de [u8],
    pub fields: &'de [(usize, usize)],
}

impl<'de> de::Deserializer<'de> for Deserializer<'de> {
    type Error = FrameError;

    fn deserialize_enum<V: Visitor<'de>>(
        self,
        _: &'static str,
        variants: &'static [&'static str],
        visitor: V,
    ) -> Result<V::Value, FrameError> {
        let (tag, fields, null) = match self.bytes.first() {
            Some(b'*') => {
                let (&(start, end), rest) = self.fields.split_first().ok_or(FrameError::Invalid)?;
                (&self.bytes[start..end], rest, false)
            }
            Some(b'+') => {
                let &(start, end) = self.fields.first().ok_or(FrameError::Invalid)?;
                (&self.bytes[start..end], &self.fields[..0], false)
            }
            Some(b'-') => (b"ERROR".as_slice(), self.fields, false),
            Some(b'$') => (b"VALUE".as_slice(), self.fields, self.bytes == b"$-1\r\n"),
            _ => return Err(FrameError::Invalid),
        };
        let variant = variants
            .iter()
            .find(|name| {
                if self.bytes.first() == Some(&b'*') {
                    name.as_bytes().eq_ignore_ascii_case(tag)
                } else {
                    name.as_bytes() == tag
                }
            })
            .ok_or(FrameError::Invalid)?;
        visitor.visit_enum(Message {
            variant,
            bytes: self.bytes,
            fields,
            null,
        })
    }

    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, FrameError> {
        Err(FrameError::Invalid)
    }
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char str string bytes byte_buf
        option unit unit_struct newtype_struct seq tuple tuple_struct map struct identifier ignored_any
    }
}

struct Message<'de> {
    variant: &'static str,
    bytes: &'de [u8],
    fields: &'de [(usize, usize)],
    null: bool,
}

impl<'de> de::EnumAccess<'de> for Message<'de> {
    type Error = FrameError;
    type Variant = Self;
    fn variant_seed<V: DeserializeSeed<'de>>(
        self,
        seed: V,
    ) -> Result<(V::Value, Self), FrameError> {
        Ok((seed.deserialize(self.variant.into_deserializer())?, self))
    }
}

impl<'de> de::VariantAccess<'de> for Message<'de> {
    type Error = FrameError;
    fn unit_variant(self) -> Result<(), FrameError> {
        if self.fields.is_empty() {
            Ok(())
        } else {
            Err(FrameError::Invalid)
        }
    }
    fn newtype_variant_seed<T: DeserializeSeed<'de>>(
        self,
        seed: T,
    ) -> Result<T::Value, FrameError> {
        let &[(start, end)] = self.fields else {
            return Err(FrameError::Invalid);
        };
        seed.deserialize(Field(if self.null {
            None
        } else {
            Some(&self.bytes[start..end])
        }))
    }
    fn tuple_variant<V: Visitor<'de>>(
        self,
        len: usize,
        visitor: V,
    ) -> Result<V::Value, FrameError> {
        if self.fields.len() != len {
            return Err(FrameError::Invalid);
        }
        let fields = self
            .fields
            .iter()
            .map(|&(start, end)| Field(Some(&self.bytes[start..end])));
        visitor.visit_seq(de::value::SeqDeserializer::new(fields))
    }
    fn struct_variant<V: Visitor<'de>>(
        self,
        _: &'static [&'static str],
        _: V,
    ) -> Result<V::Value, FrameError> {
        Err(FrameError::Invalid)
    }
}

struct Field<'de>(Option<&'de [u8]>);
impl<'de> IntoDeserializer<'de, FrameError> for Field<'de> {
    type Deserializer = Self;
    fn into_deserializer(self) -> Self {
        self
    }
}
impl<'de> de::Deserializer<'de> for Field<'de> {
    type Error = FrameError;
    fn deserialize_any<V: Visitor<'de>>(self, _: V) -> Result<V::Value, FrameError> {
        Err(FrameError::Invalid)
    }
    fn deserialize_bytes<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, FrameError> {
        visitor.visit_borrowed_bytes(self.0.ok_or(FrameError::Invalid)?)
    }
    fn deserialize_str<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, FrameError> {
        let text = std::str::from_utf8(self.0.ok_or(FrameError::Invalid)?)
            .map_err(|_| FrameError::Invalid)?;
        visitor.visit_borrowed_str(text)
    }
    fn deserialize_option<V: Visitor<'de>>(self, visitor: V) -> Result<V::Value, FrameError> {
        if self.0.is_some() {
            visitor.visit_some(self)
        } else {
            visitor.visit_none()
        }
    }
    serde::forward_to_deserialize_any! {
        bool i8 i16 i32 i64 u8 u16 u32 u64 f32 f64 char string byte_buf unit
        unit_struct newtype_struct seq tuple tuple_struct map struct enum identifier ignored_any
    }
}
