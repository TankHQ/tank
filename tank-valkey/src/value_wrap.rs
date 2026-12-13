use anyhow::anyhow;
use redis::{FromRedisValue, RedisWrite, ToRedisArgs};
use std::collections::HashMap;
use tank_core::AsValue;

#[derive(PartialEq, Eq, Hash, Debug)]
pub(crate) struct ValueWrap<'a>(pub(crate) tank_core::Value<'a>);

impl<'a> ValueWrap<'a> {
    /// Decodes a reply using the declared column type. Bulk strings carry raw bytes, so binary and JSON columns keep their shape.
    pub(crate) fn decode(
        value: redis::Value,
        expected: &tank_core::Value<'_>,
    ) -> Result<Self, tank_core::Error> {
        Ok(match (expected, value) {
            (tank_core::Value::Blob(..), redis::Value::BulkString(v)) => {
                tank_core::Value::Blob(Some(v.into()))
            }
            (tank_core::Value::Json(..), redis::Value::BulkString(v)) => tank_core::Value::Json(
                Some(serde_json::from_slice(&v).map_err(tank_core::Error::new)?),
            ),
            (
                tank_core::Value::Array(_, t, ..) | tank_core::Value::List(_, t, ..),
                redis::Value::Array(v) | redis::Value::Set(v),
            ) => {
                let values = v
                    .into_iter()
                    .map(|v| Self::decode(v, &t.element).map(|v| v.0))
                    .collect::<Result<Vec<_>, tank_core::Error>>()?;
                tank_core::Value::List(
                    if values.is_empty() {
                        None
                    } else {
                        Some(values.into_boxed_slice())
                    },
                    Box::new(tank_core::CollectionType {
                        element: t.element.as_null().into_owned(),
                        len: 0,
                    }),
                )
            }
            (tank_core::Value::Map(_, t, ..), redis::Value::Map(v)) => {
                let mut entries = HashMap::with_capacity(v.len());
                for (k, v) in v {
                    entries.insert(
                        Self::decode(k, &t.key)?.0.into_owned(),
                        Self::decode(v, &t.value)?.0.into_owned(),
                    );
                }
                tank_core::Value::Map(
                    if entries.is_empty() {
                        None
                    } else {
                        Some(Box::new(entries))
                    },
                    Box::new(tank_core::MapType {
                        key: t.key.as_null().into_owned(),
                        value: t.value.as_null().into_owned(),
                    }),
                )
            }
            (_, value) => Self::try_from(value)?.0,
        }
        .into())
    }
}

impl FromRedisValue for ValueWrap<'_> {
    fn from_redis_value(value: redis::Value) -> Result<Self, redis::ParsingError> {
        Self::try_from(value).map_err(|e| format!("{e}").into())
    }
}

impl ToRedisArgs for ValueWrap<'_> {
    fn write_redis_args<W>(&self, out: &mut W)
    where
        W: ?Sized + RedisWrite,
    {
        match &self.0 {
            tank_core::Value::Boolean(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Int8(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Int16(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Int32(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Int64(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Int128(Some(v), ..) => (*v).write_redis_args(out),
            tank_core::Value::UInt8(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::UInt16(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::UInt32(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::UInt64(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::UInt128(Some(v), ..) => (*v).write_redis_args(out),
            tank_core::Value::Float32(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Float64(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Decimal(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Char(Some(v), ..) => v.to_string().write_redis_args(out),
            tank_core::Value::Date(Some(..), ..)
            | tank_core::Value::Time(Some(..), ..)
            | tank_core::Value::Timestamp(Some(..), ..)
            | tank_core::Value::TimestampWithTimezone(Some(..), ..)
            | tank_core::Value::Interval(Some(..), ..)
            | tank_core::Value::Uuid(Some(..), ..)
            | tank_core::Value::IpAddr(Some(..), ..) => {
                if let Ok(v) = self
                    .0
                    .clone()
                    .try_as(&tank_core::Value::Varchar(None))
                    .inspect_err(|e| {
                        log::error!("{e:#}");
                    })
                {
                    ValueWrap(v).write_redis_args(out);
                }
            }
            tank_core::Value::Varchar(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Blob(Some(v), ..) => v.write_redis_args(out),
            tank_core::Value::Array(Some(v), ..) => v
                .into_iter()
                .map(|v| ValueWrap(v.as_value()))
                .collect::<Vec<_>>()
                .write_redis_args(out),
            tank_core::Value::List(Some(v), ..) => v
                .into_iter()
                .map(|v| ValueWrap(v.as_value()))
                .collect::<Vec<_>>()
                .write_redis_args(out),
            tank_core::Value::Map(Some(v), ..) => v
                .iter()
                .map(|(k, v)| (ValueWrap(k.as_value()), ValueWrap(v.as_value())))
                .collect::<HashMap<_, _>>()
                .write_redis_args(out),
            tank_core::Value::Json(Some(v), ..) if !v.is_null() => {
                v.to_string().write_redis_args(out)
            }
            tank_core::Value::Struct(Some(v), ..) => v
                .into_iter()
                .map(|(k, v)| (k, ValueWrap(v.as_value())))
                .collect::<HashMap<_, _>>()
                .write_redis_args(out),
            tank_core::Value::Unknown(Some(v), ..) => v.write_redis_args(out),
            v if v.is_null() => None::<i32>.write_redis_args(out), // This writes nothing
            v => {
                log::error!("tank::Value variant `{v:?}` is not supported by Valkey/Redis",)
            }
        }
    }
}

impl<'a> From<ValueWrap<'a>> for tank_core::Value<'a> {
    fn from(value: ValueWrap<'a>) -> Self {
        value.0
    }
}

impl<'a> From<tank_core::Value<'a>> for ValueWrap<'a> {
    fn from(value: tank_core::Value<'a>) -> Self {
        Self(value)
    }
}

impl TryFrom<redis::Value> for ValueWrap<'_> {
    type Error = tank_core::Error;

    fn try_from(value: redis::Value) -> Result<Self, Self::Error> {
        Ok(match value {
            redis::Value::Nil => tank_core::Value::Null,
            redis::Value::Boolean(v) => tank_core::Value::Boolean(Some(v)),
            redis::Value::Int(v) => tank_core::Value::Int64(Some(v)),
            redis::Value::Double(v) => tank_core::Value::Float64(Some(v)),
            redis::Value::SimpleString(v) => tank_core::Value::Varchar(Some(v.into())),
            redis::Value::BulkString(items) => {
                tank_core::Value::Varchar(Some(String::from_utf8(items)?.into()))
            }
            redis::Value::Array(v) | redis::Value::Set(v) => {
                let mut it = v
                    .into_iter()
                    .map(|v| Ok::<_, tank_core::Error>(ValueWrap::try_from(v)?.into()));
                let first = it.next().transpose()?;
                let element = first
                    .as_ref()
                    .map(tank_core::Value::as_null)
                    .unwrap_or(tank_core::Value::Null);
                let mut it = first.map(|v| Ok(v)).into_iter().chain(it).peekable();
                tank_core::Value::List(
                    if it.peek().is_some() {
                        Some(it.collect::<Result<Vec<_>, _>>()?.into_boxed_slice())
                    } else {
                        None
                    },
                    Box::new(tank_core::CollectionType { element, len: 0 }),
                )
            }
            redis::Value::Map(v) => {
                let mut it = v
                    .into_iter()
                    .map(|(k, v)| {
                        Ok::<_, tank_core::Error>((
                            ValueWrap::try_from(k)?.0.into_owned(),
                            ValueWrap::try_from(v)?.0.into_owned(),
                        ))
                    })
                    .peekable();
                let first = it.next().transpose()?;
                let (key, value) = first
                    .as_ref()
                    .map(|(k, v)| (k.as_null(), v.as_null()))
                    .unwrap_or((tank_core::Value::Null, tank_core::Value::Null));
                let mut it = first.map(|v| Ok(v)).into_iter().chain(it).peekable();
                tank_core::Value::Map(
                    if it.peek().is_some() {
                        Some(Box::new(it.collect::<Result<HashMap<_, _>, _>>()?))
                    } else {
                        None
                    },
                    Box::new(tank_core::MapType { key, value }),
                )
            }
            redis::Value::Attribute { data, .. } => ValueWrap::from_redis_value(*data)?.into(),
            redis::Value::VerbatimString { text, .. } => {
                tank_core::Value::Varchar(Some(text.into()))
            }
            redis::Value::BigNumber(v) => tank_core::Value::Varchar(Some(v.to_string().into())),
            v => {
                return Err(anyhow!("Unexpected Valkey/Redis value {v:?}"));
            }
        }
        .into())
    }
}

impl TryFrom<ValueWrap<'_>> for redis::Value {
    type Error = tank_core::Error;

    fn try_from(value: ValueWrap) -> Result<Self, Self::Error> {
        let value: tank_core::Value = value.into();
        Ok(match value {
            v if v.is_null() => redis::Value::Nil,
            tank_core::Value::Boolean(Some(v)) => redis::Value::Boolean(v),
            tank_core::Value::Int8(..)
            | tank_core::Value::Int16(..)
            | tank_core::Value::Int32(..)
            | tank_core::Value::Int64(..)
            | tank_core::Value::Int128(..)
            | tank_core::Value::UInt8(..)
            | tank_core::Value::UInt16(..)
            | tank_core::Value::UInt32(..)
            | tank_core::Value::UInt64(..)
            | tank_core::Value::UInt128(..) => {
                let tank_core::Value::Int64(Some(v)) =
                    value.try_as(&tank_core::Value::Int64(None))?
                else {
                    return Err(anyhow!(
                        "Expected an Int64 value while converting to redis::Value"
                    ));
                };
                redis::Value::Int(v)
            }
            tank_core::Value::Float32(..)
            | tank_core::Value::Float64(..)
            | tank_core::Value::Decimal(..) => {
                let tank_core::Value::Float64(Some(v)) =
                    value.try_as(&tank_core::Value::Float64(None))?
                else {
                    return Err(anyhow!(
                        "Expected a Float64 value while converting to redis::Value"
                    ));
                };
                redis::Value::Double(v)
            }
            tank_core::Value::Char(..)
            | tank_core::Value::Varchar(..)
            | tank_core::Value::Date(..)
            | tank_core::Value::Time(..)
            | tank_core::Value::Timestamp(..)
            | tank_core::Value::TimestampWithTimezone(..)
            | tank_core::Value::Interval(..)
            | tank_core::Value::Uuid(..)
            | tank_core::Value::IpAddr(..)
            | tank_core::Value::Unknown(..) => {
                let tank_core::Value::Varchar(Some(v)) =
                    value.try_as(&tank_core::Value::Varchar(None))?
                else {
                    return Err(anyhow!(
                        "Expected a Varchar value while converting to redis::Value"
                    ));
                };
                redis::Value::BulkString(v.as_bytes().into())
            }
            tank_core::Value::Json(Some(v)) => redis::Value::BulkString(v.to_string().into_bytes()),
            tank_core::Value::Blob(Some(v)) => redis::Value::BulkString(v.into_owned()),
            tank_core::Value::Array(Some(v), ..) => redis::Value::Array(
                v.into_iter()
                    .map(|v| {
                        let v: ValueWrap<'_> = v.into();
                        redis::Value::try_from(v)
                    })
                    .collect::<Result<_, _>>()?,
            ),
            tank_core::Value::List(Some(v), ..) => redis::Value::Array(
                v.into_iter()
                    .map(|v| {
                        let v: ValueWrap<'_> = v.into();
                        redis::Value::try_from(v)
                    })
                    .collect::<Result<_, _>>()?,
            ),
            tank_core::Value::Map(Some(v), ..) => redis::Value::Map(
                v.into_iter()
                    .map(|(k, v)| {
                        let k: ValueWrap<'_> = k.into();
                        let v: ValueWrap<'_> = v.into();
                        Ok::<_, tank_core::Error>((
                            redis::Value::try_from(k)?,
                            redis::Value::try_from(v)?,
                        ))
                    })
                    .collect::<Result<_, _>>()?,
            ),
            tank_core::Value::Struct(Some(v), ..) => redis::Value::Map(
                v.into_iter()
                    .map(|(k, v)| {
                        let k: ValueWrap<'_> = tank_core::Value::Varchar(Some(k.into())).into();
                        let v: ValueWrap<'_> = v.into();
                        Ok::<_, tank_core::Error>((
                            redis::Value::try_from(k)?,
                            redis::Value::try_from(v)?,
                        ))
                    })
                    .collect::<Result<_, _>>()?,
            ),
            _ => {
                return Err(anyhow!(
                    "Unexpected tank::Value variant for Redis conversion"
                ));
            }
        })
    }
}
