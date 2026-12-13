use crate::{
    interval_wrap::IntervalWrap,
    util::{extract_value, flatten_array},
};
use anyhow::anyhow;
use bytes::BytesMut;
use postgres_protocol::types::array_to_sql;
use postgres_types::{FromSql, IsNull, ToSql, Type, to_sql_checked};
use rust_decimal::{Decimal, prelude::FromPrimitive};
use std::{borrow::Cow, error::Error};
use tank_core::Value;

#[derive(Clone, Debug)]
pub(crate) struct ValueWrap<'a>(pub(crate) Cow<'a, Value<'a>>);

impl Default for ValueWrap<'_> {
    fn default() -> Self {
        Self(Cow::Borrowed(&Value::Null))
    }
}

impl<'a> FromSql<'a> for ValueWrap<'a> {
    fn from_sql(ty: &Type, raw: &'a [u8]) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Self::from_sql_nullable(ty, Some(raw))
    }
    fn from_sql_null(ty: &Type) -> Result<Self, Box<dyn Error + Sync + Send>> {
        Self::from_sql_nullable(ty, None)
    }
    fn from_sql_nullable(
        ty: &Type,
        raw: Option<&'a [u8]>,
    ) -> Result<Self, Box<dyn Error + Sync + Send>> {
        extract_value(ty, raw).map(Into::into)
    }

    fn accepts(_t: &Type) -> bool {
        true
    }
}

impl ToSql for ValueWrap<'_> {
    fn to_sql(&self, t: &Type, out: &mut BytesMut) -> Result<IsNull, Box<dyn Error + Sync + Send>>
    where
        Self: Sized,
    {
        match &self.0.as_ref() {
            Value::Null => None::<String>.to_sql(t, out),
            Value::Boolean(v) => v.to_sql(t, out),
            Value::Int8(v) => v.map(|v| v as i16).to_sql(t, out),
            Value::Int16(v) => v.to_sql(t, out),
            Value::Int32(v) => v.to_sql(t, out),
            Value::Int64(v) => v.to_sql(t, out),
            Value::Int128(v) => v
                .as_deref()
                .map(|v| {
                    Decimal::from_i128(*v).ok_or_else(|| {
                        anyhow!("Value {v}: i128 does not fit into Postgres NUMERIC")
                    })
                })
                .transpose()?
                .to_sql(t, out),
            Value::UInt8(v) => v.map(|v| v as i16).to_sql(t, out),
            Value::UInt16(v) => v.map(|v| v as i32).to_sql(t, out),
            Value::UInt32(v) => v.map(|v| v as i64).to_sql(t, out),
            Value::UInt64(v) => v.map(Decimal::from).to_sql(t, out),
            Value::UInt128(v) => v
                .as_deref()
                .map(|v| {
                    Decimal::from_u128(*v).ok_or_else(|| {
                        anyhow!("Value {v}: u128 does not fit into Postgres NUMERIC")
                    })
                })
                .transpose()?
                .to_sql(t, out),
            Value::Float32(v) => v.to_sql(t, out),
            Value::Float64(v) => v.to_sql(t, out),
            Value::Decimal(v, _, _) => v.to_sql(t, out),
            Value::Char(v) => v.map(|v| v.to_string()).to_sql(t, out),
            Value::Varchar(v) => v.to_sql(t, out),
            Value::Blob(v) => v.as_deref().to_sql(t, out),
            Value::Date(v) => v.to_sql(t, out),
            Value::Time(v) => v.to_sql(t, out),
            Value::Timestamp(v) => v.to_sql(t, out),
            Value::TimestampWithTimezone(v) => v.to_sql(t, out),
            Value::Interval(v) => v.map(IntervalWrap).to_sql(t, out),
            Value::Uuid(v) => v.to_sql(t, out),
            Value::IpAddr(v) => v.to_sql(t, out),
            Value::Array(v, collection_t) | Value::List(v, collection_t) => match v {
                Some(v) => {
                    let (vector, dimensions, element_type) =
                        flatten_array(v, &collection_t.element);
                    array_to_sql(
                        dimensions,
                        element_type.oid(),
                        vector.into_iter().map(|v| ValueWrap(Cow::Borrowed(v))),
                        |e, w| match e.to_sql(&element_type, w)? {
                            IsNull::No => Ok(postgres_protocol::IsNull::No),
                            IsNull::Yes => Ok(postgres_protocol::IsNull::Yes),
                        },
                        out,
                    )?;
                    Ok(IsNull::No)
                }
                None => None::<Vec<ValueWrap>>.to_sql(t, out),
            },
            Value::Json(Some(v)) if !v.is_null() => {
                if *t == Type::JSONB {
                    out.extend_from_slice(&[1]);
                }
                out.extend_from_slice(v.to_string().as_bytes());
                Ok(IsNull::No)
            }
            Value::Json(..) | Value::Map(None, ..) | Value::Struct(None, ..) => Ok(IsNull::Yes),
            Value::Map(Some(..), ..) | Value::Struct(Some(..), ..) => {
                let Value::Json(Some(v)) = self.0.as_ref().clone().try_as(&Value::Json(None))?
                else {
                    return Ok(IsNull::Yes);
                };
                if *t == Type::JSONB {
                    out.extend_from_slice(&[1]);
                }
                out.extend_from_slice(v.to_string().as_bytes());
                Ok(IsNull::No)
            }
            _ => {
                return Err(anyhow!(
                    "tank::Value variant `{:?}` is not supported by Postgres",
                    &self.0
                )
                .into());
            }
        }
    }

    fn accepts(_t: &Type) -> bool
    where
        Self: Sized,
    {
        true
    }

    to_sql_checked!();
}

impl<'a> From<&'a Value<'a>> for ValueWrap<'a> {
    fn from(value: &'a Value<'a>) -> Self {
        ValueWrap(Cow::Borrowed(value))
    }
}

impl<'a> From<Value<'a>> for ValueWrap<'a> {
    fn from(value: Value<'a>) -> Self {
        ValueWrap(Cow::Owned(value))
    }
}
