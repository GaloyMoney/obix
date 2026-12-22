//! The only code that turns an outbox payload into stored JSON.
//!
//! # Payload contract
//!
//! A payload handed to obix must serialize to JSON whose integers all fit in
//! `u64` or `i64`. obix refuses anything else when it serializes the payload,
//! before a row is written. A type that needs a larger value writes it as a
//! string.
//!
//! The check is a [`Formatter`] that rejects out-of-range `u128`/`i128`, so it
//! runs in the same single pass that writes the JSON, with no
//! [`serde_json::Value`] tree. Rejection errors are static: they never contain
//! the offending value or any other part of the payload.

use std::io;

use serde::Serialize;
use serde_json::{
    ser::{CompactFormatter, Formatter, Serializer},
    value::RawValue,
};
use sqlx::{
    Decode, Encode, Postgres, Type,
    encode::IsNull,
    error::BoxDynError,
    postgres::{PgArgumentBuffer, PgHasArrayType, PgTypeInfo, PgValueFormat, PgValueRef},
    types::Json,
};

use crate::out::RawPayload;

struct PayloadFormatter;

fn out_of_range() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "payload integer outside the 64-bit range; write it as a string",
    )
}

impl Formatter for PayloadFormatter {
    fn write_u128<W: ?Sized + io::Write>(&mut self, w: &mut W, v: u128) -> io::Result<()> {
        if v > u128::from(u64::MAX) {
            return Err(out_of_range());
        }
        CompactFormatter.write_u128(w, v)
    }

    fn write_i128<W: ?Sized + io::Write>(&mut self, w: &mut W, v: i128) -> io::Result<()> {
        if v > i128::from(u64::MAX) || v < i128::from(i64::MIN) {
            return Err(out_of_range());
        }
        CompactFormatter.write_i128(w, v)
    }
}

/// The stored JSON text of a payload. Fails if the payload holds an integer
/// outside the 64-bit range.
///
/// A [`RawValue`] inside the payload is copied verbatim and is *not* checked;
/// the check applies where the typed value is serialized.
#[doc(hidden)]
pub fn serialize_payload<T: Serialize + ?Sized>(
    value: &T,
) -> Result<PayloadJson, serde_json::Error> {
    let mut buf = Vec::with_capacity(128);
    let mut ser = Serializer::with_formatter(&mut buf, PayloadFormatter);
    value.serialize(&mut ser)?;
    Ok(PayloadJson(buf))
}

/// [`serialize_payload`], then wrapped as an in-memory [`RawPayload`]. This
/// re-parses the text, so keep it off hot paths.
#[doc(hidden)]
pub fn serialize_raw_payload<T: Serialize + ?Sized>(
    value: &T,
) -> Result<RawPayload, serde_json::Error> {
    let json = String::from_utf8(serialize_payload(value)?.0).expect("serde_json writes UTF-8");
    RawValue::from_string(json)
}

/// Raw payload JSON bytes, bound to and read from Postgres as `jsonb` (or
/// `jsonb[]`) without building an intermediate [`serde_json::Value`] tree.
/// Writes go through [`serialize_payload`]; reads copy the wire bytes straight
/// out of the `PgValueRef` so the caller can deserialize directly into `P`.
#[doc(hidden)]
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PayloadJson(Vec<u8>);

impl PayloadJson {
    pub fn as_bytes(&self) -> &[u8] {
        &self.0
    }

    pub fn from_bytes(bytes: Vec<u8>) -> Self {
        Self(bytes)
    }
}

impl Type<Postgres> for PayloadJson {
    fn type_info() -> PgTypeInfo {
        <Json<()> as Type<Postgres>>::type_info()
    }

    // `jsonb` only: the encoding below carries the jsonb version byte, which
    // a plain `json` column would reject.
    fn compatible(ty: &PgTypeInfo) -> bool {
        *ty == <Self as Type<Postgres>>::type_info()
    }
}

impl PgHasArrayType for PayloadJson {
    fn array_type_info() -> PgTypeInfo {
        <Json<()> as PgHasArrayType>::array_type_info()
    }

    fn array_compatible(ty: &PgTypeInfo) -> bool {
        *ty == <Self as PgHasArrayType>::array_type_info()
    }
}

impl Encode<'_, Postgres> for PayloadJson {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        // JSONB version byte
        buf.push(1);
        buf.extend_from_slice(&self.0);
        Ok(IsNull::No)
    }
}

impl<'r> Decode<'r, Postgres> for PayloadJson {
    fn decode(value: PgValueRef<'r>) -> Result<Self, BoxDynError> {
        let bytes = match value.format() {
            PgValueFormat::Binary => {
                let buf = value.as_bytes()?;
                if buf.first() != Some(&1) {
                    return Err(
                        format!("unsupported JSONB format version: {:?}", buf.first()).into(),
                    );
                }
                &buf[1..]
            }
            PgValueFormat::Text => value.as_bytes()?,
        };
        Ok(Self(bytes.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde::Serialize;

    use super::*;

    fn ok<T: Serialize>(v: T) -> String {
        let Ok(json) = serialize_payload(&v) else {
            panic!("in range payload was refused");
        };
        String::from_utf8(json.0).unwrap()
    }

    fn rejected<T: Serialize>(v: T) {
        let err = serialize_payload(&v).err().expect("out of range");
        assert!(err.to_string().contains("64-bit range"), "{err}");
    }

    const OVER_U64: u128 = u64::MAX as u128 + 1;
    const UNDER_I64: i128 = i64::MIN as i128 - 1;

    #[test]
    fn boundaries_pass() {
        assert_eq!(ok(0u128), "0");
        assert_eq!(ok(u64::MAX as u128), u64::MAX.to_string());
        assert_eq!(ok(i64::MIN as i128), i64::MIN.to_string());
        assert_eq!(ok(i64::MAX as i128), i64::MAX.to_string());
        assert_eq!(ok(u64::MAX as i128), u64::MAX.to_string());
    }

    #[test]
    fn out_of_range_rejected() {
        rejected(OVER_U64);
        rejected(u128::MAX);
        rejected(UNDER_I64);
        rejected(i128::MIN);
        rejected(i128::from(u64::MAX) + 1);
        rejected(i128::MAX);
    }

    #[derive(Serialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum Tagged {
        Big { amount: u128 },
    }

    #[derive(Serialize)]
    struct Inner {
        amount: u128,
    }

    #[derive(Serialize)]
    struct Flat {
        id: u8,
        #[serde(flatten)]
        inner: Inner,
    }

    #[test]
    fn rejected_wherever_the_integer_sits() {
        rejected(Tagged::Big { amount: u128::MAX });
        rejected(vec![1u128, OVER_U64]);
        rejected(Some(OVER_U64));
        rejected(Flat {
            id: 1,
            inner: Inner { amount: OVER_U64 },
        });
        rejected(BTreeMap::from([("k", OVER_U64)]));
        rejected(BTreeMap::from([(OVER_U64, 1u8)]));
        rejected(BTreeMap::from([(UNDER_I64, 1u8)]));
    }

    #[test]
    fn in_range_payloads_match_serde_json() {
        let tagged = Tagged::Big {
            amount: u64::MAX as u128,
        };
        assert_eq!(ok(&tagged), serde_json::to_string(&tagged).unwrap());
        let flat = Flat {
            id: 7,
            inner: Inner { amount: 42 },
        };
        assert_eq!(ok(&flat), serde_json::to_string(&flat).unwrap());
        let map = BTreeMap::from([("a", vec![Some(1i128), None, Some(-5)])]);
        assert_eq!(ok(&map), serde_json::to_string(&map).unwrap());
        let text = "quote \" and \u{1F600}";
        assert_eq!(ok(text), serde_json::to_string(text).unwrap());
    }

    #[test]
    fn error_does_not_leak_the_value() {
        let digits = u128::MAX.to_string();
        let err = serialize_payload(&Tagged::Big { amount: u128::MAX })
            .err()
            .unwrap();
        let shown = format!("{err} {err:?}");
        assert!(!shown.contains(&digits[..10]), "{shown}");
        assert!(!shown.contains("amount"), "{shown}");
    }

    #[test]
    fn raw_payload_round_trips() {
        let raw = serialize_raw_payload(&Tagged::Big { amount: 5 }).unwrap();
        assert_eq!(raw.get(), r#"{"type":"big","amount":5}"#);
        assert!(serialize_raw_payload(&Tagged::Big { amount: OVER_U64 }).is_err());
    }

    #[test]
    fn payload_json_bind_type() {
        assert_eq!(
            <PayloadJson as Type<Postgres>>::type_info(),
            <Json<()> as Type<Postgres>>::type_info()
        );
        assert_eq!(
            <PayloadJson as PgHasArrayType>::array_type_info(),
            <Json<()> as PgHasArrayType>::array_type_info()
        );
        let mut buf = PgArgumentBuffer::default();
        let json = serialize_payload(&BTreeMap::from([("a", 1u8)]))
            .ok()
            .unwrap();
        let is_null = json.encode_by_ref(&mut buf).unwrap();
        assert!(matches!(is_null, IsNull::No));
        assert_eq!(&buf[..], b"\x01{\"a\":1}");
        assert_eq!(json.as_bytes(), b"{\"a\":1}");
        assert_eq!(PayloadJson::from_bytes(b"{\"a\":1}".to_vec()), json);
    }
}
