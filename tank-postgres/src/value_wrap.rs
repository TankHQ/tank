use crate::interval_wrap::IntervalWrap;
use anyhow::anyhow;
use bytes::BytesMut;
use core::hash::BuildHasher;
use postgres_protocol::types::{ArrayDimension, array_to_sql};
use postgres_types::{IsNull, ToSql, Type, to_sql_checked};
use rust_decimal::{Decimal, prelude::FromPrimitive};
use std::error::Error;
use tank_core::{Value, ValueOwned};
use wtx::{
    codec::Encode,
    database::{
        StmtCmd, Typed,
        client::postgres::{Postgres, PostgresEncodeWrapper, Ty},
    },
};

/// A statement command carrying both the SQL text and the parameter types.
///
/// `wtx` caches prepared statements by the hash returned from
/// [`wtx::database::StmtCmd`]. Hashing only the SQL would reuse a statement
/// whose parameter OIDs were inferred from a previous binding of the same SQL
/// with different types, producing a wire-level size mismatch. Including the
/// parameter OIDs in the hash keeps distinct bindings distinct.
#[derive(Debug)]
pub(crate) struct TankStmt<'a> {
    pub(crate) sql: &'a str,
    params: &'a [TankParam],
}

impl<'a> TankStmt<'a> {
    #[inline]
    pub(crate) const fn new(sql: &'a str, params: &'a [TankParam]) -> Self {
        Self { sql, params }
    }
}

impl StmtCmd for TankStmt<'_> {
    #[inline]
    fn cmd(&self) -> Option<&str> {
        Some(self.sql)
    }

    #[inline]
    fn hash(&self, hasher: &mut impl BuildHasher) -> u64 {
        let mut h = hasher.hash_one(self.sql);
        for param in self.params {
            let ty = u32::from(param.ty);
            h = h
                .wrapping_mul(0x100_0000_01b3)
                .wrapping_add(hasher.hash_one(ty));
        }
        h
    }
}

/// A single parameter to bind, pre-encoded into the PostgreSQL binary format.
///
/// The value is serialized once with the existing `postgres-types` codecs, so
/// the wtx encoder only has to copy bytes around. A slice of these implements
/// [`wtx::database::RecordValues`] through wtx's blanket `&[T]` impl.
#[derive(Debug, Clone)]
pub(crate) struct TankParam {
    pub(crate) ty: Ty,
    pub(crate) is_null: bool,
    pub(crate) bytes: BytesMut,
}

impl TankParam {
    fn new(value: &Value<'_>) -> tank_core::Result<Self> {
        let mut param = Self {
            ty: Ty::Unknown,
            is_null: true,
            bytes: BytesMut::new(),
        };
        param.encode_value(value)?;
        Ok(param)
    }

    fn encode_value(&mut self, value: &Value<'_>) -> tank_core::Result<()> {
        let (pg_ty, wtx_ty) = ValueSql::value_to_postgres_type(value);
        self.bytes.clear();
        self.is_null = match ValueSql(value).to_sql(&pg_ty, &mut self.bytes) {
            Ok(IsNull::Yes) => true,
            Ok(IsNull::No) => false,
            Err(e) => {
                return Err(anyhow!("Could not encode parameter {value:?}: {e}"));
            }
        };
        self.ty = wtx_ty;
        Ok(())
    }

    /// Encodes a list of tank values into bindable parameters.
    pub(crate) fn encode_all(
        values: &[ValueOwned],
        params: &mut Vec<Self>,
    ) -> tank_core::Result<()> {
        params.truncate(values.len());
        for (index, value) in values.iter().enumerate() {
            if let Some(param) = params.get_mut(index) {
                param.encode_value(value)?;
            } else {
                params.push(Self::new(value)?);
            }
        }
        Ok(())
    }
}

impl Encode<Postgres<wtx::Error>> for TankParam {
    #[inline]
    fn encode(&self, ew: &mut PostgresEncodeWrapper<'_>) -> Result<(), wtx::Error> {
        ew.buffer()
            .extend_from_copyable_slice(&self.bytes)
            .map_err(wtx::Error::from)?;
        Ok(())
    }

    #[inline]
    fn is_null(&self) -> bool {
        self.is_null
    }
}

impl Typed<Postgres<wtx::Error>> for TankParam {
    #[inline]
    fn runtime_ty(&self) -> Option<Ty> {
        Some(self.ty)
    }

    #[inline]
    fn static_ty() -> Option<Ty> {
        None
    }
}

/// A `ToSql` adapter over a borrowed tank [`Value`].
#[derive(Debug)]
struct ValueSql<'a>(&'a Value<'a>);

impl<'a> ValueSql<'a> {
    fn flatten_array(
        values: &'a [Value<'a>],
        mut element_type: &'a Value<'a>,
    ) -> (Vec<&'a Value<'a>>, Vec<ArrayDimension>, Type) {
        let mut dimensions = Vec::new();
        let mut current_level = values;
        let mut total_capacity = 1_usize;
        loop {
            let len = current_level.len();
            dimensions.push(ArrayDimension {
                len: i32::try_from(len).unwrap_or(i32::MAX),
                lower_bound: 1,
            });
            total_capacity = total_capacity.saturating_mul(len);
            if len == 0 {
                total_capacity = 0;
                break;
            }
            match current_level.first() {
                Some(Value::Array(Some(inner), ..) | Value::List(Some(inner), ..)) => {
                    current_level = inner;
                }
                _ => break,
            }
        }
        loop {
            match element_type {
                Value::Array(.., t) | Value::List(.., t) => element_type = &t.element,
                _ => break,
            }
        }
        let (pg_type, _) = Self::value_to_postgres_type(element_type);
        let mut collector = Vec::with_capacity(total_capacity);
        Self::flatten_recursive(values, &mut collector);
        (collector, dimensions, pg_type)
    }

    fn flatten_recursive(values: &'a [Value<'a>], collector: &mut Vec<&'a Value<'a>>) {
        for value in values {
            match value {
                Value::Array(Some(inner), ..) | Value::List(Some(inner), ..) => {
                    Self::flatten_recursive(inner, collector);
                }
                Value::Array(None, ..) | Value::List(None, ..) => {}
                _ => collector.push(value),
            }
        }
    }

    fn value_to_postgres_type(value: &Value) -> (Type, Ty) {
        match value {
            Value::Boolean(..) => (Type::BOOL, Ty::Bool),
            Value::Int8(..) => (Type::INT2, Ty::Int2),
            Value::Int16(..) => (Type::INT2, Ty::Int2),
            Value::Int32(..) => (Type::INT4, Ty::Int4),
            Value::Int64(..) => (Type::INT8, Ty::Int8),
            Value::Int128(..) => (Type::NUMERIC, Ty::Numeric),
            Value::UInt8(..) => (Type::INT2, Ty::Int2),
            Value::UInt16(..) => (Type::INT4, Ty::Int4),
            Value::UInt32(..) => (Type::INT8, Ty::Int8),
            Value::UInt64(..) => (Type::NUMERIC, Ty::Numeric),
            Value::UInt128(..) => (Type::NUMERIC, Ty::Numeric),
            Value::Float32(..) => (Type::FLOAT4, Ty::Float4),
            Value::Float64(..) => (Type::FLOAT8, Ty::Float8),
            Value::Decimal(.., _, _) => (Type::NUMERIC, Ty::Numeric),
            Value::Char(..) => (Type::BPCHAR, Ty::Bpchar),
            Value::Varchar(..) => (Type::TEXT, Ty::Text),
            Value::Blob(..) => (Type::BYTEA, Ty::Bytea),
            Value::Date(..) => (Type::DATE, Ty::Date),
            Value::Time(..) => (Type::TIME, Ty::Time),
            Value::Timestamp(..) => (Type::TIMESTAMP, Ty::Timestamp),
            Value::TimestampWithTimezone(..) => (Type::TIMESTAMPTZ, Ty::Timestamptz),
            Value::Interval(..) => (Type::INTERVAL, Ty::Interval),
            Value::Uuid(..) => (Type::UUID, Ty::Uuid),
            Value::IpAddr(..) => (Type::INET, Ty::Inet),
            Value::Array(.., t) | Value::List(.., t) => match &t.element {
                Value::Boolean(..) => (Type::BOOL_ARRAY, Ty::BoolArray),
                Value::Int8(..) => (Type::INT2_ARRAY, Ty::Int2Array),
                Value::Int16(..) => (Type::INT2_ARRAY, Ty::Int2Array),
                Value::Int32(..) => (Type::INT4_ARRAY, Ty::Int4Array),
                Value::Int64(..) => (Type::INT8_ARRAY, Ty::Int8Array),
                Value::Int128(..) => (Type::NUMERIC_ARRAY, Ty::NumericArray),
                Value::UInt8(..) => (Type::INT2_ARRAY, Ty::Int2Array),
                Value::UInt16(..) => (Type::INT4_ARRAY, Ty::Int4Array),
                Value::UInt32(..) => (Type::INT8_ARRAY, Ty::Int8Array),
                Value::UInt64(..) => (Type::NUMERIC_ARRAY, Ty::NumericArray),
                Value::UInt128(..) => (Type::NUMERIC_ARRAY, Ty::NumericArray),
                Value::Float32(..) => (Type::FLOAT4_ARRAY, Ty::Float4Array),
                Value::Float64(..) => (Type::FLOAT8_ARRAY, Ty::Float8Array),
                Value::Decimal(..) => (Type::NUMERIC_ARRAY, Ty::NumericArray),
                Value::Char(..) => (Type::BPCHAR_ARRAY, Ty::BpcharArray),
                Value::Varchar(..) => (Type::TEXT_ARRAY, Ty::TextArray),
                Value::Blob(..) => (Type::BYTEA_ARRAY, Ty::ByteaArray),
                Value::Date(..) => (Type::DATE_ARRAY, Ty::DateArray),
                Value::Time(..) => (Type::TIME_ARRAY, Ty::TimeArray),
                Value::Timestamp(..) => (Type::TIMESTAMP_ARRAY, Ty::TimestampArray),
                Value::TimestampWithTimezone(..) => (Type::TIMESTAMPTZ_ARRAY, Ty::TimestamptzArray),
                Value::Interval(..) => (Type::INTERVAL_ARRAY, Ty::IntervalArray),
                Value::Uuid(..) => (Type::UUID_ARRAY, Ty::UuidArray),
                Value::IpAddr(..) => (Type::INET_ARRAY, Ty::InetArray),
                Value::Array(..) | Value::List(..) => Self::value_to_postgres_type(&t.element),
                Value::Map(..) | Value::Json(..) | Value::Struct(..) => {
                    (Type::JSON_ARRAY, Ty::JsonArray)
                }
                _ => (Type::UNKNOWN, Ty::Unknown),
            },
            Value::Map(..) | Value::Json(..) | Value::Struct(..) => (Type::JSON, Ty::Json),
            _ => (Type::UNKNOWN, Ty::Unknown),
        }
    }
}

impl ToSql for ValueSql<'_> {
    fn to_sql(
        &self,
        ty: &Type,
        out: &mut BytesMut,
    ) -> Result<IsNull, Box<dyn Error + Sync + Send>> {
        match self.0 {
            Value::Null => None::<String>.to_sql(ty, out),
            Value::Boolean(v) => v.to_sql(ty, out),
            Value::Int8(v) => v.map(|v| v as i16).to_sql(ty, out),
            Value::Int16(v) => v.to_sql(ty, out),
            Value::Int32(v) => v.to_sql(ty, out),
            Value::Int64(v) => v.to_sql(ty, out),
            Value::Int128(v) => v
                .as_deref()
                .map(|v| {
                    Decimal::from_i128(*v).ok_or_else(|| {
                        anyhow!("Value {v}: i128 does not fit into Postgres NUMERIC")
                    })
                })
                .transpose()?
                .to_sql(ty, out),
            Value::UInt8(v) => v.map(|v| v as i16).to_sql(ty, out),
            Value::UInt16(v) => v.map(|v| v as i32).to_sql(ty, out),
            Value::UInt32(v) => v.map(|v| v as i64).to_sql(ty, out),
            Value::UInt64(v) => v.map(Decimal::from).to_sql(ty, out),
            Value::UInt128(v) => v
                .as_deref()
                .map(|v| {
                    Decimal::from_u128(*v).ok_or_else(|| {
                        anyhow!("Value {v}: u128 does not fit into Postgres NUMERIC")
                    })
                })
                .transpose()?
                .to_sql(ty, out),
            Value::Float32(v) => v.to_sql(ty, out),
            Value::Float64(v) => v.to_sql(ty, out),
            Value::Decimal(v, _, _) => v.to_sql(ty, out),
            Value::Char(v) => v.map(|v| v.to_string()).to_sql(ty, out),
            Value::Varchar(v) => v.to_sql(ty, out),
            Value::Blob(v) => v.as_deref().to_sql(ty, out),
            Value::Date(v) => v.to_sql(ty, out),
            Value::Time(v) => v.to_sql(ty, out),
            Value::Timestamp(v) => v.to_sql(ty, out),
            Value::TimestampWithTimezone(v) => v.to_sql(ty, out),
            Value::Interval(v) => v.map(IntervalWrap).to_sql(ty, out),
            Value::Uuid(v) => v.to_sql(ty, out),
            Value::IpAddr(v) => v.to_sql(ty, out),
            Value::Array(v, element) | Value::List(v, element) => match v {
                Some(v) => {
                    let (vector, dimensions, element_type) =
                        Self::flatten_array(v, &element.element);
                    array_to_sql(
                        dimensions,
                        element_type.oid(),
                        vector.into_iter().map(ValueSql),
                        |e, w| match e.to_sql(&element_type, w)? {
                            IsNull::No => Ok(postgres_protocol::IsNull::No),
                            IsNull::Yes => Ok(postgres_protocol::IsNull::Yes),
                        },
                        out,
                    )?;
                    Ok(IsNull::No)
                }
                None => None::<Vec<ValueSql>>.to_sql(ty, out),
            },
            Value::Json(Some(v)) if !v.is_null() => {
                if *ty == Type::JSONB {
                    out.extend_from_slice(&[1]);
                }
                out.extend_from_slice(v.to_string().as_bytes());
                Ok(IsNull::No)
            }
            Value::Json(..) | Value::Map(None, ..) | Value::Struct(None, ..) => Ok(IsNull::Yes),
            Value::Map(Some(..), ..) | Value::Struct(Some(..), ..) => {
                let Value::Json(Some(v)) = self.0.clone().try_as(&Value::Json(None))? else {
                    return Ok(IsNull::Yes);
                };
                if *ty == Type::JSONB {
                    out.extend_from_slice(&[1]);
                }
                out.extend_from_slice(v.to_string().as_bytes());
                Ok(IsNull::No)
            }
            _ => Err(anyhow!("Value variant `{:?}` is not supported by Postgres", self.0).into()),
        }
    }

    fn accepts(_ty: &Type) -> bool {
        true
    }

    to_sql_checked!();
}
