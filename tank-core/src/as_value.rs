use crate::{
    CollectionType, FixedDecimal, Interval, MapType, Result, StructType, Value, ValueOwned,
    consume_while, extract_number, truncate_long,
};
use anyhow::{Context, anyhow};
use rust_decimal::{
    Decimal,
    prelude::{FromPrimitive, ToPrimitive},
};
use std::{
    any,
    borrow::Cow,
    cell::{Cell, RefCell},
    cmp::min,
    collections::{BTreeMap, HashMap, LinkedList, VecDeque},
    hash::Hash,
    mem,
    net::IpAddr,
    num::{
        NonZeroI8, NonZeroI16, NonZeroI32, NonZeroI64, NonZeroI128, NonZeroIsize, NonZeroU8,
        NonZeroU16, NonZeroU32, NonZeroU64, NonZeroU128, NonZeroUsize,
    },
    rc::Rc,
    sync::{Arc, RwLock},
};
use time::{PrimitiveDateTime, UtcDateTime};
use uuid::Uuid;
#[cfg(feature = "chrono")]
use {
    crate::{month_to_number, number_to_month},
    chrono::{Datelike, Offset, Timelike},
};

/// Converts Rust inputs to values and decodes supported destination types.
pub trait AsValue {
    /// Return NULL variant.
    fn as_empty_value() -> ValueOwned;
    /// Convert to a value, retaining borrows for at most the lifetime of `Self`.
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a;
    /// Decode into `Self`. Input-only implementations can use the default.
    fn decode_value(_value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        Err(anyhow!(
            "Decoding into {} is not implemented",
            any::type_name::<Self>()
        ))
    }
    /// Parse string.
    fn parse(input: impl AsRef<str>) -> Result<Self>
    where
        Self: Sized,
    {
        Err(anyhow!(
            "Cannot parse '{}' as {} (the parse method is not implemented)",
            truncate_long(input.as_ref()),
            any::type_name::<Self>()
        ))
    }
}

impl AsValue for Value<'_> {
    fn as_empty_value() -> ValueOwned {
        Value::Null
    }
    #[inline(always)]
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        self
    }
    #[inline(always)]
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        Ok(value.as_value().into_owned())
    }
}

impl AsValue for &Value<'_> {
    fn as_empty_value() -> ValueOwned {
        Value::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        match self {
            Value::Null => Value::Null,
            Value::Boolean(v) => Value::Boolean(*v),
            Value::Int8(v) => Value::Int8(*v),
            Value::Int16(v) => Value::Int16(*v),
            Value::Int32(v) => Value::Int32(*v),
            Value::Int64(v) => Value::Int64(*v),
            Value::Int128(v) => Value::Int128(v.as_deref().copied().map(Box::new)),
            Value::UInt8(v) => Value::UInt8(*v),
            Value::UInt16(v) => Value::UInt16(*v),
            Value::UInt32(v) => Value::UInt32(*v),
            Value::UInt64(v) => Value::UInt64(*v),
            Value::UInt128(v) => Value::UInt128(v.as_deref().copied().map(Box::new)),
            Value::Float32(v) => Value::Float32(*v),
            Value::Float64(v) => Value::Float64(*v),
            Value::Decimal(v, w, s) => Value::Decimal(*v, *w, *s),
            Value::Char(v) => Value::Char(*v),
            Value::Varchar(v) => Value::Varchar(v.as_deref().map(Cow::Borrowed)),
            Value::Blob(v) => Value::Blob(v.as_deref().map(Cow::Borrowed)),
            Value::Date(v) => Value::Date(*v),
            Value::Time(v) => Value::Time(*v),
            Value::Timestamp(v) => Value::Timestamp(*v),
            Value::TimestampWithTimezone(v) => Value::TimestampWithTimezone(*v),
            Value::Interval(v) => Value::Interval(*v),
            Value::Uuid(v) => Value::Uuid(*v),
            Value::IpAddr(v) => Value::IpAddr(*v),
            Value::Array(v, t) => Value::Array(
                v.as_ref()
                    .map(|v| v.iter().map(AsValue::as_value).collect()),
                Box::new(CollectionType {
                    element: (&t.element).as_value(),
                    len: t.len,
                }),
            ),
            Value::List(v, t) => Value::List(
                v.as_ref()
                    .map(|v| v.iter().map(AsValue::as_value).collect()),
                Box::new(CollectionType {
                    element: (&t.element).as_value(),
                    len: t.len,
                }),
            ),
            Value::Map(v, t) => Value::Map(
                v.as_ref().map(|v| {
                    Box::new(
                        v.iter()
                            .map(|(k, v)| (k.as_value(), v.as_value()))
                            .collect(),
                    )
                }),
                Box::new(MapType {
                    key: (&t.key).as_value(),
                    value: (&t.value).as_value(),
                }),
            ),
            Value::Json(v) => Value::Json(v.clone()),
            Value::Struct(v, t) => Value::Struct(
                v.as_ref()
                    .map(|v| v.iter().map(|(k, v)| (k.clone(), v.as_value())).collect()),
                Box::new(StructType {
                    fields: t
                        .fields
                        .iter()
                        .map(|(k, v)| (k.clone(), v.as_value()))
                        .collect(),
                    name: t.name.clone(),
                }),
            ),
            Value::Unknown(v) => Value::Unknown(v.as_deref().map(Cow::Borrowed)),
        }
    }
}

impl<'a> From<&'a str> for Value<'a> {
    #[inline(always)]
    fn from(value: &'a str) -> Self {
        Value::Varchar(Some(Cow::Borrowed(value)))
    }
}

macro_rules! impl_as_value {
    (@box $source:ty, $destination:path $(, $pat_rest:pat => $expr_rest:expr)* $(,)?) => {
        impl_as_value!(@impl $source, $destination, |s| Box::new(s), ($destination(Some(v), ..)) => *v $(, $pat_rest => $expr_rest)*);
    };
    ($source:ty, $destination:path $(, $pat_rest:pat => $expr_rest:expr)* $(,)?) => {
        impl_as_value!(@impl $source, $destination, |s| s as _, (val @ $destination(Some(v), ..)) => { mem::forget(val); v as _ } $(, $pat_rest => $expr_rest)*);
    };
    (@impl $source:ty, $destination:path, |$s:ident| $wrap:expr, ($fast_pat:pat) => $unwrap:expr $(, $pat_rest:pat => $expr_rest:expr)* $(,)?) => {
        impl AsValue for $source {
            #[inline(always)]
            fn as_empty_value() -> ValueOwned {
                $destination(None)
            }
            #[inline(always)]
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                let $s = self;
                $destination(Some($wrap))
            }
            #[inline(always)]
            fn decode_value(value: impl AsValue) -> Result<Self> {
                match value.as_value() {
                    $fast_pat => Ok($unwrap),
                    mut other => {
                        let res = fallback(&mut other);
                        // Pass `&mut` so the fast arm stays in registers (by-value spills `Value` to the stack because too large).
                        // Fallback replaced other with Value::Null, so skip redundant drop check on return.
                        #[inline(never)]
                        fn fallback(value: &mut Value<'_>) -> Result<$source> {
                            let value = mem::take(value);
                            match value {
                                $($pat_rest => $expr_rest,)*
                                Value::Int8(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: i8 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::Int16(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: i16 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::Int32(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: i32 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::Int64(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: i64 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::Int128(Some(v), ..) => <$source>::try_from(*v).map_err(|_| {
                                    anyhow!("Value {v}: i128 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::UInt8(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: u8 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::UInt16(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: u16 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::UInt32(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: u32 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::UInt64(Some(v), ..) => <$source>::try_from(v).map_err(|_| {
                                    anyhow!("Value {v}: u64 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::UInt128(Some(v), ..) => <$source>::try_from(*v).map_err(|_| {
                                    anyhow!("Value {v}: u128 is out of range for {}", any::type_name::<$source>())
                                }),
                                Value::Float64(Some(v), ..) => {
                                    if v.is_finite() && v.fract() == 0.0 {
                                        let min = <$source>::MIN as f64;
                                        let max_exclusive = <$source>::MAX as f64 + 1.0;
                                        if v >= min && v < max_exclusive {
                                            return Ok(v as $source);
                                        }
                                    }
                                    Err(anyhow!(
                                        "Value {v}: f64 does not fit into {}",
                                        any::type_name::<$source>(),
                                    ))
                                }
                                Value::Float32(Some(v), ..) => {
                                    <$source>::decode_value(Value::Float64(Some(v as f64)))
                                }
                                Value::Varchar(Some(ref v), ..) => <$source as AsValue>::parse(v).with_context(|| {
                                    format!("While parsing a {} from `{}`", any::type_name::<$source>(), v)
                                }),
                                Value::Json(Some(serde_json::Value::Number(v)), ..) => {
                                    if let Some(n) = v.as_i128() {
                                        <$source>::try_from(n).map_err(|_| {
                                            anyhow!(
                                                "Value {v} from json number is out of range for {}",
                                                any::type_name::<$source>(),
                                            )
                                        })
                                    } else if let Some(n) = v.as_u128() {
                                        <$source>::try_from(n).map_err(|_| {
                                            anyhow!(
                                                "Value {v} from json number is out of range for {}",
                                                any::type_name::<$source>(),
                                            )
                                        })
                                    } else if let Some(f) = v.as_f64() {
                                        <$source>::decode_value(Value::Float64(Some(f)))
                                    } else {
                                        Err(anyhow!(
                                            "Value {v} from json number is out of range for {}",
                                            any::type_name::<$source>(),
                                        ))
                                    }
                                }
                                Value::Json(Some(serde_json::Value::String(ref v)), ..) => <$source as AsValue>::parse(v),
                                Value::Unknown(Some(ref v), ..) => <$source>::parse(v).with_context(|| {
                                    format!("While parsing a {} from `{}`", any::type_name::<$source>(), v)
                                }),
                                _ => Err(anyhow!(
                                    "Cannot convert {value:?} to {}",
                                    any::type_name::<$source>(),
                                )),
                            }
                        }
                        mem::forget(other);
                        res
                    }
                }
            }
            fn parse(input: impl AsRef<str>) -> Result<Self> {
                input.as_ref().parse::<Self>().map_err(Into::into)
            }
        }
        impl AsValue for &$source {
            fn as_empty_value() -> ValueOwned {
                <$source>::as_empty_value()
            }
            #[inline(always)]
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                (*self).as_value()
            }
        }
    };
}

macro_rules! impl_int_decimal {
    ($source:ty, $destination:path, $to_fn:ident $(, @box $($box:tt)?)?) => {
        impl_as_value!(
            $(@box $($box)?)? $source,
            $destination,
            Value::Decimal(Some(v), ..) => {
                let make_error = || anyhow!("Value {v}: Decimal does not fit into {}", any::type_name::<$source>());
                if !v.is_integer() {
                    return Err(make_error().context("The value is not an integer"));
                }
                v.$to_fn().ok_or_else(make_error)
            }
        );
    };
}

impl_as_value!(i8, Value::Int8);
impl_as_value!(i16, Value::Int16);
impl_int_decimal!(i32, Value::Int32, to_i32);
impl_int_decimal!(i64, Value::Int64, to_i64);
impl_int_decimal!(i128, Value::Int128, to_i128, @box);
impl_int_decimal!(isize, Value::Int64, to_isize);
impl_as_value!(u8, Value::UInt8);
impl_as_value!(u16, Value::UInt16);
impl_as_value!(u32, Value::UInt32);
impl_int_decimal!(u64, Value::UInt64, to_u64);
impl_int_decimal!(u128, Value::UInt128, to_u128, @box);
impl_int_decimal!(usize, Value::UInt64, to_usize);

macro_rules! impl_as_value {
    ($source:ty, $helper:path) => {
        impl AsValue for $source {
            #[inline(always)]
            fn as_empty_value() -> ValueOwned {
                <$helper>::as_empty_value()
            }
            fn as_value<'a>(self) -> Value<'a>
            where
                Self: 'a,
            {
                AsValue::as_value(Into::<$helper>::into(self))
            }
            fn decode_value(value: impl AsValue) -> Result<Self>
            where
                Self: Sized,
            {
                Ok(<$helper as AsValue>::decode_value(value)?.try_into()?)
            }
        }
        impl AsValue for &$source {
            fn as_empty_value() -> ValueOwned {
                <$source>::as_empty_value()
            }
            fn as_value<'a>(self) -> Value<'a>
            where
                Self: 'a,
            {
                (*self).as_value()
            }
        }
    };
}

impl_as_value!(NonZeroI8, i8);
impl_as_value!(NonZeroI16, i16);
impl_as_value!(NonZeroI32, i32);
impl_as_value!(NonZeroI64, i64);
impl_as_value!(NonZeroI128, i128);
impl_as_value!(NonZeroIsize, isize);
impl_as_value!(NonZeroU8, u8);
impl_as_value!(NonZeroU16, u16);
impl_as_value!(NonZeroU32, u32);
impl_as_value!(NonZeroU64, u64);
impl_as_value!(NonZeroU128, u128);
impl_as_value!(NonZeroUsize, usize);

macro_rules! impl_as_value {
    (@reference $source:ty) => {
        impl AsValue for &$source {
            fn as_empty_value() -> ValueOwned {
                <$source>::as_empty_value()
            }
            #[inline(always)]
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                (*self).as_value()
            }
        }
    };
    (@copy $source:ty { $($body:tt)* }) => {
        impl AsValue for $source { $($body)* }
        impl_as_value!(@reference $source);
    };
    (String, $destination:path, $($rest:tt)*) => {
        impl_as_value!(
            @owned String,
            ($destination(Some(v), ..)) => match v {
                // Match `Cow` variant directly so `to_owned()` inlines instead of calling `<String as From<Cow<str>>>::from`.
                Cow::Borrowed(v) => v.to_owned(),
                Cow::Owned(v) => v,
            },
            $destination,
            $($rest)*
        );
        impl AsValue for &String {
            fn as_empty_value() -> ValueOwned {
                String::as_empty_value()
            }
            #[inline(always)]
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                self.as_str().as_value()
            }
        }
    };
    ($source:ty, $destination:path, $($rest:tt)*) => {
        impl_as_value!(@owned $source, (val @ $destination(Some(v), ..)) => { mem::forget(val); v.into() }, $destination, $($rest)*);
        impl_as_value!(@reference $source);
    };
    (@owned $source:ty, ($fast_pat:pat) => $unwrap:expr, $destination:path, $extract:expr $(, $pat_rest:pat => $expr_rest:expr)* $(,)?) => {
        impl AsValue for $source {
            #[inline(always)]
            fn as_empty_value() -> ValueOwned {
                $destination(None)
            }
            #[inline(always)]
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                $destination(Some(self.into()))
            }
            #[inline(always)]
            fn decode_value(value: impl AsValue) -> Result<Self> {
                match value.as_value() {
                    $fast_pat => Ok($unwrap),
                    mut other => {
                        let res = fallback(&mut other);
                        // Pass `&mut` so the fast arm stays in registers (by-value spills `Value` to the stack because too large).
                        // Fallback replaced other with Value::Null, so skip redundant drop check on return.
                        #[inline(never)]
                        fn fallback(value: &mut Value<'_>) -> Result<$source> {
                            let value = mem::take(value);
                            match value {
                                $($pat_rest => $expr_rest,)*
                                #[allow(unreachable_patterns)]
                                Value::Varchar(Some(ref v), ..) => {
                                    <$source as AsValue>::parse(v).with_context(|| {
                                        format!("While parsing a {} from `{}`", any::type_name::<$source>(), v)
                                    })
                                }
                                #[allow(unreachable_patterns)]
                                Value::Json(Some(serde_json::Value::String(ref v)), ..) => {
                                    <$source as AsValue>::parse(v)
                                }
                                Value::Unknown(Some(ref v), ..) => {
                                    <$source as AsValue>::parse(v).with_context(|| {
                                        format!("While parsing a {} from `{}`", any::type_name::<$source>(), v)
                                    })
                                }
                                _ => Err(anyhow!(
                                    "Cannot convert {value:?} to {}",
                                    any::type_name::<$source>(),
                                )),
                            }
                        }
                        mem::forget(other);
                        res
                    }
                }
            }
            fn parse(input: impl AsRef<str>) -> Result<Self> {
                $extract(input.as_ref())
            }
        }
    };
}

impl_as_value!(
    bool,
    Value::Boolean,
    |input: &str| {
        match input {
            x if x.eq_ignore_ascii_case("true") || x.eq_ignore_ascii_case("t") || x.eq("1") => Ok(true),
            x if x.eq_ignore_ascii_case("false") || x.eq_ignore_ascii_case("f") || x.eq("0") => Ok(false),
            _  => return Err(anyhow!("Cannot parse boolean from `{input}`"))
        }
    },
    Value::Int8(Some(v), ..) => Ok(v != 0),
    Value::Int16(Some(v), ..) => Ok(v != 0),
    Value::Int32(Some(v), ..) => Ok(v != 0),
    Value::Int64(Some(v), ..) => Ok(v != 0),
    Value::Int128(Some(v), ..) => Ok(*v != 0),
    Value::UInt8(Some(v), ..) => Ok(v != 0),
    Value::UInt16(Some(v), ..) => Ok(v != 0),
    Value::UInt32(Some(v), ..) => Ok(v != 0),
    Value::UInt64(Some(v), ..) => Ok(v != 0),
    Value::UInt128(Some(v), ..) => Ok(*v != 0),
    Value::Json(Some(serde_json::Value::Bool(v)), ..) => Ok(v),
    Value::Json(Some(serde_json::Value::Number(v)), ..) => {
        let n = v.as_i64();
        if n == Some(0) {
            Ok(false)
        } else if n == Some(1) {
            Ok(true)
        } else {
            Err(anyhow!("Cannot convert json number `{v:?}` to bool"))
        }
    },
);

impl_as_value!(
    f32,
    Value::Float32,
    |input: &str| Ok(input.parse::<f32>()?),
    Value::Float64(Some(v), ..) => Ok(v as _),
    Value::Decimal(Some(v), ..) => Ok(v.try_into()?),
    Value::Json(Some(serde_json::Value::Number(v)), ..) => {
        let Some(v) = v.as_f64() else {
            return Err(anyhow!("Cannot convert json number `{v:?}` to f32"));
        };
        Ok(v as _)
    }
);

impl_as_value!(
    f64,
    Value::Float64,
    |input: &str| Ok(input.parse::<f64>()?),
    Value::Float32(Some(v), ..) => Ok(v as _),
    Value::Decimal(Some(v), ..) => Ok(v.try_into()?),
    Value::Json(Some(serde_json::Value::Number(v)), ..) => {
        let Some(v) = v.as_f64() else {
            return Err(anyhow!("Cannot convert json number `{v:?}` to f64"));
        };
        Ok(v)
    }
);

impl_as_value!(
    char,
    Value::Char,
    |input: &str| {
        if input.chars().count() != 1 {
            return Err(anyhow!("Cannot convert `{input:?}` to char"))
        }
        input
            .chars()
            .next()
            .ok_or_else(|| anyhow!("Cannot convert `{input:?}` to char"))
    },
    Value::Varchar(Some(v), ..) => {
        if v.chars().count() != 1 {
            return Err(anyhow!(
                "Cannot convert varchar `{}` to char because it has more than one character",
                truncate_long(&v)
            ))
        }
        v.chars()
            .next()
            .ok_or_else(|| anyhow!("Cannot convert varchar `{}` to char", truncate_long(&v)))
    },
    Value::Json(Some(serde_json::Value::String(v)), ..) => {
        if v.chars().count() != 1 {
            return Err(anyhow!(
                "Cannot convert json `{}` to char because it has more than one character",
                truncate_long(&v)
            ))
        }
        v.chars()
            .next()
            .ok_or_else(|| anyhow!("Cannot convert json `{}` to char", truncate_long(&v)))
    },
    value @ (
        Value::Int8(Some(..), ..)
        | Value::Int16(Some(..), ..)
        | Value::Int32(Some(..), ..)
        | Value::Int64(Some(..), ..)
        | Value::Int128(Some(..), ..)
        | Value::UInt8(Some(..), ..)
        | Value::UInt16(Some(..), ..)
        | Value::UInt32(Some(..), ..)
        | Value::UInt64(Some(..), ..)
        | Value::UInt128(Some(..), ..)
    ) => {
        let code = u32::decode_value(value.clone()).map_err(|_| {
            anyhow!("Cannot convert {value:?} to char because it is not a valid unicode scalar value")
        })?;
        char::from_u32(code).ok_or_else(|| {
            anyhow!("Cannot convert {value:?} to char because it is not a valid unicode scalar value")
        })
    }
);

impl_as_value!(
    String,
    Value::Varchar,
    |input: &str| {
        Ok(input.into())
    },
    v @ (
        Value::Int8(Some(..), ..)
        | Value::Int16(Some(..), ..)
        | Value::Int32(Some(..), ..)
        | Value::Int64(Some(..), ..)
        | Value::Int128(Some(..), ..)
        | Value::UInt8(Some(..), ..)
        | Value::UInt16(Some(..), ..)
        | Value::UInt32(Some(..), ..)
        | Value::UInt64(Some(..), ..)
        | Value::UInt128(Some(..), ..)
        | Value::Float32(Some(..), ..)
        | Value::Float64(Some(..), ..)
        | Value::Decimal(Some(..), ..)
        | Value::Char(Some(..), ..)
        | Value::Date(Some(..), ..)
        | Value::Time(Some(..), ..)
        | Value::Timestamp(Some(..), ..)
        | Value::TimestampWithTimezone(Some(..), ..)
        | Value::Interval(Some(..), ..)
        | Value::Uuid(Some(..), ..)
        | Value::IpAddr(Some(..), ..)
    ) => Ok(v.to_string()),
    Value::Json(Some(serde_json::Value::String(v)), ..) => Ok(v),
);

impl AsValue for &str {
    fn as_empty_value() -> ValueOwned {
        String::as_empty_value()
    }
    #[inline(always)]
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Varchar(Some(self.into()))
    }
}

impl AsValue for Box<[u8]> {
    #[inline(always)]
    fn as_empty_value() -> ValueOwned {
        Value::Blob(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Blob(Some(Cow::Owned(self.into_vec())))
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        let value = value.as_value();
        match value {
            Value::Blob(Some(v), ..) => Ok(v.into_owned().into_boxed_slice()),
            Value::Varchar(Some(v), ..) => <Self as AsValue>::parse(v),
            Value::Unknown(Some(v), ..) => <Self as AsValue>::parse(v),
            Value::Json(Some(serde_json::Value::String(v)), ..) => <Self as AsValue>::parse(v),
            other => Err(anyhow!(
                "Cannot convert {other:?} to {}",
                any::type_name::<Self>()
            )),
        }
    }
    fn parse(input: impl AsRef<str>) -> Result<Self> {
        let mut input = input.as_ref();
        if let Some(rest) = input.strip_prefix("\\x") {
            input = rest;
        }
        let filter_x = input.contains('x');
        let result = if filter_x {
            hex::decode(input.chars().filter(|c| *c != 'x').collect::<String>())
        } else {
            hex::decode(input)
        }
        .map(Into::into)
        .context(format!(
            "While decoding `{}` as {}",
            truncate_long(input),
            any::type_name::<Self>()
        ))?;
        Ok(result)
    }
}

impl AsValue for &Box<[u8]> {
    fn as_empty_value() -> ValueOwned {
        Box::<[u8]>::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Blob(Some(Cow::Borrowed(self)))
    }
}

impl_as_value!(Interval, Value::Interval, |mut input: &str| {
    let make_context = || anyhow!("Cannot parse interval from `{}`", truncate_long(input));
    if let Some(quote) = input.chars().next().filter(|c| *c == '"' || *c == '\'')
        && let Some(rest) = input.strip_prefix(quote)
    {
        if !rest.ends_with(quote) {
            return Err(make_context());
        }
        input = rest.trim_end_matches(quote);
    }
    let mut interval = Interval::ZERO;
    loop {
        let mut cur = input;
        let Ok(count) = extract_number::<true>(&mut cur).parse::<i128>() else {
            break;
        };
        cur = cur.trim_start();
        let unit = consume_while(&mut cur, char::is_ascii_alphabetic);
        if unit.is_empty() {
            break;
        }
        let count64 = count.clamp(i64::MIN as i128, i64::MAX as i128) as i64;
        match unit {
            x if x.eq_ignore_ascii_case("y")
                || x.eq_ignore_ascii_case("year")
                || x.eq_ignore_ascii_case("years") =>
            {
                interval += Interval::from_years(count64)
            }
            x if x.eq_ignore_ascii_case("mon")
                || x.eq_ignore_ascii_case("mons")
                || x.eq_ignore_ascii_case("month")
                || x.eq_ignore_ascii_case("months") =>
            {
                interval += Interval::from_months(count64)
            }
            x if x.eq_ignore_ascii_case("d")
                || x.eq_ignore_ascii_case("day")
                || x.eq_ignore_ascii_case("days") =>
            {
                interval += Interval::from_days(count64)
            }
            x if x.eq_ignore_ascii_case("h")
                || x.eq_ignore_ascii_case("hour")
                || x.eq_ignore_ascii_case("hours") =>
            {
                interval += Interval::from_hours(count64)
            }
            x if x.eq_ignore_ascii_case("min")
                || x.eq_ignore_ascii_case("mins")
                || x.eq_ignore_ascii_case("minute")
                || x.eq_ignore_ascii_case("minutes") =>
            {
                interval += Interval::from_mins(count64)
            }
            x if x.eq_ignore_ascii_case("s")
                || x.eq_ignore_ascii_case("sec")
                || x.eq_ignore_ascii_case("secs")
                || x.eq_ignore_ascii_case("second")
                || x.eq_ignore_ascii_case("seconds") =>
            {
                interval += Interval::from_secs(count64)
            }
            x if x.eq_ignore_ascii_case("micro")
                || x.eq_ignore_ascii_case("micros")
                || x.eq_ignore_ascii_case("microsecond")
                || x.eq_ignore_ascii_case("microseconds") =>
            {
                interval += Interval::from_micros(count)
            }
            x if x.eq_ignore_ascii_case("ns")
                || x.eq_ignore_ascii_case("nano")
                || x.eq_ignore_ascii_case("nanos")
                || x.eq_ignore_ascii_case("nanosecond")
                || x.eq_ignore_ascii_case("nanoseconds") =>
            {
                interval += Interval::from_nanos(count)
            }
            _ => return Err(make_context()),
        }
        input = cur.trim_start();
    }
    let neg = if let Some(rest) = input.strip_prefix('-') {
        input = rest.trim_ascii_start();
        true
    } else {
        false
    };
    let mut time_interval = Interval::ZERO;
    let clamp64 = |n: u64| min(n, i64::MAX as u64) as i64;
    let num = extract_number::<true>(&mut input);
    if !num.is_empty() {
        let num = num.parse::<u64>().with_context(make_context)?;
        time_interval += Interval::from_hours(clamp64(num));
        if let Some(rest) = input.strip_prefix(':') {
            input = rest;
            let num = extract_number::<false>(&mut input).parse::<u64>()?;
            if input.is_empty() {
                return Err(make_context());
            }
            time_interval += Interval::from_mins(clamp64(num));
            if let Some(rest) = input.strip_prefix(':') {
                input = rest;
                let num = extract_number::<false>(&mut input)
                    .parse::<u64>()
                    .with_context(make_context)?;
                time_interval += Interval::from_secs(clamp64(num));
                if let Some(rest) = input.strip_prefix('.') {
                    input = rest;
                    let fraction = extract_number::<false>(&mut input);
                    if fraction.is_empty() || fraction.len() > 9 {
                        return Err(anyhow!("Sub-nanosecond precision cannot be represented"))
                            .with_context(make_context);
                    }
                    let nanos = fraction
                        .parse::<i128>()
                        .with_context(make_context)?
                        .saturating_mul(10_i128.pow((9 - fraction.len()) as u32));
                    time_interval += Interval::from_nanos(nanos);
                }
            }
        }
        if neg {
            interval -= time_interval;
        } else {
            interval += time_interval;
        }
    }
    if !input.is_empty() {
        return Err(make_context());
    }
    Ok(interval)
});

impl_as_value!(std::time::Duration, Value::Interval, |v| {
    <Interval as AsValue>::parse(v).map(Into::into)
});

impl_as_value!(time::Duration, Value::Interval, |v| {
    <Interval as AsValue>::parse(v).map(Into::into)
});

impl_as_value!(Uuid, Value::Uuid, |input: &str| {
    let uuid = Uuid::parse_str(input)
        .with_context(|| format!("Cannot parse a uuid value from `{}`", truncate_long(input)))?;
    Ok(uuid)
});

impl_as_value!(IpAddr, Value::IpAddr, |input: &str| {
    let address = input.parse::<IpAddr>()?;
    Ok(match address {
        IpAddr::V6(v6) => v6.to_ipv4_mapped().map(IpAddr::V4).unwrap_or(address),
        IpAddr::V4(..) => address,
    })
});

/// Parses `$value` against each of the given formats, returning the first
/// successful parse and advancing `$value` past the consumed input.
///
/// Yields `None` when no format matches, and deliberately never builds an `anyhow::Error`.
macro_rules! parse_time {
    ($value: ident, $($formats:tt),+ $(,)?) => {
        'value: {
            const FORMATS: &[&[::time::format_description::BorrowedFormatItem<'static>]] =
                &[$(::time::macros::format_description!($formats)),+];
            for format in FORMATS {
                let mut parsed = ::time::parsing::Parsed::new();
                let remaining = parsed.parse_items($value.as_bytes(), format);
                if let Ok(remaining) = remaining {
                    if let Ok(result) = parsed.try_into()
                        && let Ok(rest) = ::std::str::from_utf8(remaining)
                    {
                        $value = rest;
                        break 'value Some(result);
                    }
                }
            }
            None
        }
    }
}

impl_as_value!(
    time::Date,
    Value::Date,
    |input: &str| {
        let mut value = input;
        let mut result: time::Date = parse_time!(value, "[year]-[month]-[day]")
            .ok_or_else(|| anyhow!("Cannot parse `{}` as time::Date", truncate_long(input)))?;
        {
            let mut attempt = value.trim_start();
            let suffix = consume_while(&mut attempt, char::is_ascii_alphabetic);
            if suffix.eq_ignore_ascii_case("bc") {
                result =
                    time::Date::from_calendar_date(-(result.year() - 1), result.month(), result.day())?;
                value = attempt;
            }
            if suffix.eq_ignore_ascii_case("ad") {
                value = attempt
            }
        }
        if !value.is_empty() {
            return Err(anyhow!("Cannot parse `{}` as time::Date", truncate_long(input)))
        }
        Ok(result)
    },
    Value::Timestamp(Some(v), ..) => {
        if v.time() != time::Time::MIDNIGHT {
            return Err(anyhow!("Timestamp {v:?} cannot be converted to date because the time part is not midnight"))
        }
        Ok(v.date())
    },
);

impl_as_value!(
    time::Time,
    Value::Time,
    |mut input: &str| {
        let result: time::Time = parse_time!(
            input,
            "[hour]:[minute]:[second].[subsecond]",
            "[hour]:[minute]:[second]",
            "[hour]:[minute]",
        )
        .ok_or_else(|| anyhow!("Cannot parse `{}` as time::Time", truncate_long(input)))?;
        if !input.is_empty() {
            return Err(anyhow!("Cannot parse `{}` as time::Time", truncate_long(input)))
        }
        Ok(result)
    },
    Value::Interval(Some(v), ..) => {
        let (h, m, s, ns) = v.as_hmsns();
        // The sign-carrying decomposition places the sign on the first
        // non-zero component, so every component must be checked.
        if h < 0 || m < 0 || s < 0 || ns < 0 {
            return Err(anyhow!(
                "Cannot convert negative interval `{v:?}` to `time::Time`"
            ));
        }
        let Ok(h) = u8::try_from(h) else {
            return Err(anyhow!(
                "Cannot convert interval `{v:?}` to `time::Time`: hours out of range"
            ));
        };
        time::Time::from_hms_nano(h, m as _, s as _, ns as _)
            .map_err(|e| anyhow!("Cannot convert interval `{v:?}` to time: {e:?}"))
    },
);

impl_as_value!(
    time::PrimitiveDateTime,
    Value::Timestamp,
    |mut input: &str| {
        let result: time::PrimitiveDateTime = parse_time!(
            input,
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond]",
            "[year]-[month]-[day] [hour]:[minute]:[second]",
            "[year]-[month]-[day] [hour]:[minute]",
            "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond]",
            "[year]-[month]-[day]T[hour]:[minute]:[second]",
            "[year]-[month]-[day]T[hour]:[minute]",
        )
        .ok_or_else(|| {
            anyhow!(
                "Cannot parse `{}` as time::PrimitiveDateTime",
                truncate_long(input)
            )
        })?;
        if !input.is_empty() {
            return Err(anyhow!(
                "Cannot parse `{}` as time::PrimitiveDateTime",
                truncate_long(input)
            ));
        }
        Ok(result)
    },
);

impl_as_value! { @copy UtcDateTime {
    #[inline(always)]
    fn as_empty_value() -> ValueOwned {
        time::PrimitiveDateTime::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        PrimitiveDateTime::new(self.date(), self.time()).as_value()
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        PrimitiveDateTime::decode_value(value).map(|v| Self::new(v.date(), v.time()))
    }
} }

impl_as_value!(
    time::OffsetDateTime,
    Value::TimestampWithTimezone,
    |mut input: &str| {
        let original = input;
        if let Some(result) = parse_time!(
            input,
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond][offset_hour sign:mandatory]:[offset_minute]:[offset_second]",
            "[year]-[month]-[day] [hour]:[minute]:[second][offset_hour sign:mandatory]:[offset_minute]:[offset_second]",
            "[year]-[month]-[day] [hour]:[minute][offset_hour sign:mandatory]:[offset_minute]:[offset_second]",
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond][offset_hour sign:mandatory]:[offset_minute]",
            "[year]-[month]-[day] [hour]:[minute]:[second].[subsecond][offset_hour sign:mandatory]",
            "[year]-[month]-[day] [hour]:[minute]:[second][offset_hour sign:mandatory]:[offset_minute]",
            "[year]-[month]-[day] [hour]:[minute]:[second][offset_hour sign:mandatory]",
            "[year]-[month]-[day] [hour]:[minute][offset_hour sign:mandatory]:[offset_minute]",
            "[year]-[month]-[day] [hour]:[minute][offset_hour sign:mandatory]",
            "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond][offset_hour sign:mandatory]:[offset_minute]:[offset_second]",
            "[year]-[month]-[day]T[hour]:[minute]:[second][offset_hour sign:mandatory]:[offset_minute]:[offset_second]",
            "[year]-[month]-[day]T[hour]:[minute][offset_hour sign:mandatory]:[offset_minute]:[offset_second]",
            "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond][offset_hour sign:mandatory]:[offset_minute]",
            "[year]-[month]-[day]T[hour]:[minute]:[second].[subsecond][offset_hour sign:mandatory]",
            "[year]-[month]-[day]T[hour]:[minute]:[second][offset_hour sign:mandatory]:[offset_minute]",
            "[year]-[month]-[day]T[hour]:[minute]:[second][offset_hour sign:mandatory]",
            "[year]-[month]-[day]T[hour]:[minute][offset_hour sign:mandatory]:[offset_minute]",
            "[year]-[month]-[day]T[hour]:[minute][offset_hour sign:mandatory]",
        ) {
            if input.is_empty() {
                return Ok(result);
            }
        }
        if let Ok(result) = <PrimitiveDateTime as AsValue>::parse(original) {
            return Ok(result.assume_utc());
        }
        Err(anyhow!("Cannot parse `{}` as time::OffsetDateTime", truncate_long(original)))
    },
    Value::Timestamp(Some(timestamp), ..) => Ok(timestamp.assume_utc()),
);

#[cfg(feature = "chrono")]
impl_as_value! { @copy chrono::NaiveDate {
    fn as_empty_value() -> ValueOwned {
        Value::Date(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Date(
            'date: {
                time::Date::from_calendar_date(
                    self.year(),
                    number_to_month!(
                        self.month(),
                        break 'date Err(anyhow!("Unexpected month value {}", self.month()))
                    ),
                    self.day() as _,
                )
                .map_err(Into::into)
            }
            .inspect_err(|e| {
                log::error!("Could not create a Value::Date from chrono::NaiveDate: {e:?}");
            })
            .ok(),
        )
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        let value = <time::Date as AsValue>::decode_value(value)
            .context("Could not create a chrono::NaiveDate")?;
        chrono::NaiveDate::from_ymd_opt(
            value.year(),
            month_to_number!(value.month()),
            value.day() as _,
        )
        .context("Could not create chrono::NaiveDate: from_ymd_opt returned None")
    }
} }

#[cfg(feature = "chrono")]
impl_as_value! { @copy chrono::NaiveTime {
    fn as_empty_value() -> ValueOwned {
        Value::Time(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Time(
            time::Time::from_hms_nano(
                self.hour() as _,
                self.minute() as _,
                self.second() as _,
                self.nanosecond() as _,
            )
            .inspect_err(|e| {
                log::error!("Could not create a Value::Time from chrono::NaiveTime: {e:?}",)
            })
            .ok(),
        )
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        let value = <time::Time as AsValue>::decode_value(value)
            .context("Could not create a chrono::NaiveTime")?;
        Self::from_hms_nano_opt(
            value.hour() as _,
            value.minute() as _,
            value.second() as _,
            value.nanosecond() as _,
        )
        .context("Could not create chrono::NaiveTime: from_hms_nano_opt returned None")
    }
} }

#[cfg(feature = "chrono")]
impl_as_value! { @copy chrono::NaiveDateTime {
    fn as_empty_value() -> ValueOwned {
        Value::Timestamp(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Timestamp(
            'value: {
                let Ok(date) = AsValue::decode_value(self.date().as_value()) else {
                    break 'value Err(anyhow!(
                        "Failed to convert the date part from chrono::NaiveDate to time::Date",
                    ));
                };
                let Ok(time) = AsValue::decode_value(self.time().as_value()) else {
                    break 'value Err(anyhow!(
                        "Failed to convert the time part from chrono::NaiveTime to time::Time",
                    ));
                };
                Ok(time::PrimitiveDateTime::new(date, time))
            }
            .inspect_err(|e| {
                log::error!(
                    "Could not create a Value::Timestamp from chrono::NaiveDateTime: {e:?}",
                );
            })
            .ok(),
        )
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        let value = <time::PrimitiveDateTime as AsValue>::decode_value(value)
            .context("Could not create a chrono::NaiveDateTime")?;
        let date = AsValue::decode_value(value.date().as_value())
            .context("Could not convert date part of chrono::NaiveDateTime")?;
        let time = AsValue::decode_value(value.time().as_value())
            .context("Could not convert time part of chrono::NaiveDateTime")?;
        Ok(Self::new(date, time))
    }
} }

#[cfg(feature = "chrono")]
impl_as_value! { @copy chrono::DateTime<chrono::FixedOffset> {
    fn as_empty_value() -> ValueOwned {
        Value::TimestampWithTimezone(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::TimestampWithTimezone(
            'value: {
                let Ok(date) = AsValue::decode_value(self.date_naive().as_value()) else {
                    break 'value Err(anyhow!(
                        "Failed to convert the date part from chrono::NaiveDate to time::Date",
                    ));
                };
                let Ok(time) = AsValue::decode_value(self.time().as_value()) else {
                    break 'value Err(anyhow!(
                        "Failed to convert the time part from chrono::NaiveTime to time::Time",
                    ));
                };
                let Ok(offset) =
                    time::UtcOffset::from_whole_seconds(self.offset().fix().local_minus_utc())
                else {
                    break 'value Err(anyhow!(
                        "Failed to convert the offset part from chrono::FixedOffset to time::UtcOffset",
                    ));
                };
                Ok(time::OffsetDateTime::new_in_offset(date, time, offset))
            }
            .inspect_err(|e| {
                log::error!(
                    "Could not create a Value::TimestampWithTimezone from chrono::DateTime<FixedOffset>: {e:?}",
                );
            })
            .ok(),
        )
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        let value = <time::OffsetDateTime as AsValue>::decode_value(value)
            .context("Could not create a chrono::DateTime")?;
        let utc = value.to_offset(time::UtcOffset::UTC);
        let date = AsValue::decode_value(utc.date().as_value())
            .context("Could not convert date part of chrono::DateTime")?;
        let time = AsValue::decode_value(utc.time().as_value())
            .context("Could not convert time part of chrono::DateTime")?;
        let date_time = chrono::NaiveDateTime::new(date, time);
        let offset = chrono::FixedOffset::east_opt(value.offset().whole_seconds())
            .context("Could not convert UTC offset part of chrono::DateTime")?;
        Ok(Self::from_naive_utc_and_offset(date_time, offset))
    }
} }

#[cfg(feature = "chrono")]
impl_as_value! { @copy chrono::DateTime<chrono::Utc> {
    fn as_empty_value() -> ValueOwned {
        Value::TimestampWithTimezone(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        let odt = self
            .timestamp_nanos_opt()
            .and_then(|nanos| time::OffsetDateTime::from_unix_timestamp_nanos(nanos as i128).ok());
        if odt.is_none() {
            log::error!(
                "Could not create a Value::TimestampWithTimezone from chrono::DateTime<Utc>: {self:?}",
            );
        }
        Value::TimestampWithTimezone(odt)
    }
    fn decode_value(value: impl AsValue) -> Result<Self> {
        let odt = <time::OffsetDateTime as AsValue>::decode_value(value)?;
        let utc_odt = odt.to_offset(time::UtcOffset::UTC);
        let secs = utc_odt.unix_timestamp();
        let nanos = utc_odt.nanosecond();
        Self::from_timestamp(secs, nanos)
            .ok_or_else(|| anyhow!("Timestamp out of range for chrono::DateTime<Utc>"))
    }
} }

impl_as_value! { @copy Decimal {
    #[inline(always)]
    fn as_empty_value() -> ValueOwned {
        Value::Decimal(None, 0, 0)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Decimal(Some(self), 0, self.scale() as _)
    }
    #[inline]
    fn decode_value(value: impl AsValue) -> Result<Self> {
        let mut other = match value.as_value() {
            v @ Value::Decimal(Some(decimal), ..) => {
                mem::forget(v);
                return Ok(decimal);
            }
            other => other,
        };
        let res = fallback(&mut other);
        #[inline(never)]
        fn fallback(value: &mut Value<'_>) -> Result<Decimal> {
            let value = mem::take(value);
            match value {
                Value::Int8(Some(v), ..) => Ok(Decimal::new(v as i64, 0)),
                Value::Int16(Some(v), ..) => Ok(Decimal::new(v as i64, 0)),
                Value::Int32(Some(v), ..) => Ok(Decimal::new(v as i64, 0)),
                Value::Int64(Some(v), ..) => Ok(Decimal::new(v, 0)),
                Value::Int128(Some(v), ..) => Decimal::from_i128(*v)
                    .ok_or_else(|| anyhow!("Value {v}: i128 does not fit into Decimal")),
                Value::UInt8(Some(v), ..) => Ok(Decimal::new(v as i64, 0)),
                Value::UInt16(Some(v), ..) => Ok(Decimal::new(v as i64, 0)),
                Value::UInt32(Some(v), ..) => Ok(Decimal::new(v as i64, 0)),
                Value::UInt64(Some(v), ..) => Decimal::from_u64(v)
                    .ok_or_else(|| anyhow!("Value {v}: u64 does not fit into Decimal")),
                Value::UInt128(Some(v), ..) => Decimal::from_u128(*v)
                    .ok_or_else(|| anyhow!("Value {v}: u128 does not fit into Decimal")),
                Value::Float32(Some(v), ..) => Decimal::from_f32(v)
                    .ok_or_else(|| anyhow!("Cannot convert {value:?} to Decimal")),
                Value::Float64(Some(v), ..) => Decimal::from_f64(v)
                    .ok_or_else(|| anyhow!("Cannot convert {value:?} to Decimal")),
                Value::Json(Some(serde_json::Value::Number(v)), ..) => {
                    if let Some(v) = v.as_f64()
                        && let Some(v) = Decimal::from_f64(v)
                    {
                        Ok(v)
                    } else {
                        Err(anyhow!(
                            "Value {v} from json number is out of range for Decimal",
                        ))
                    }
                }
                Value::Unknown(Some(v), ..) => Decimal::parse(&v),
                Value::Varchar(Some(v)) => Decimal::parse(&v),
                _ => Err(anyhow!("Cannot convert {value:?} to Decimal")),
            }
        }
        mem::forget(other);
        res
    }
    fn parse(input: impl AsRef<str>) -> Result<Self> {
        let input = input.as_ref();
        Ok(input.parse::<Decimal>().with_context(|| {
            anyhow!(
                "Cannot parse a decimal value from `{}`",
                truncate_long(input)
            )
        })?)
    }
} }

impl<const W: u8, const S: u8> AsValue for FixedDecimal<W, S> {
    #[inline(always)]
    fn as_empty_value() -> ValueOwned {
        Decimal::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Decimal(Some(self.0), W, S)
    }
    #[inline(always)]
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        Ok(Self(Decimal::decode_value(value)?))
    }
    fn parse(input: impl AsRef<str>) -> Result<Self> {
        <Decimal as AsValue>::parse(input).map(Into::into)
    }
}

impl<const W: u8, const S: u8> AsValue for &FixedDecimal<W, S> {
    fn as_empty_value() -> ValueOwned {
        FixedDecimal::<W, S>::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Decimal(Some(self.0), W, S)
    }
}

impl<T: AsValue, const N: usize> AsValue for [T; N] {
    fn as_empty_value() -> ValueOwned {
        Value::Array(
            None,
            Box::new(CollectionType {
                element: T::as_empty_value(),
                len: N as u32,
            }),
        )
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Array(
            Some(self.into_iter().map(AsValue::as_value).collect()),
            Box::new(CollectionType {
                element: T::as_empty_value(),
                len: N as u32,
            }),
        )
    }
    fn decode_value(value: impl AsValue) -> Result<Self> {
        let value = value.as_value();
        fn convert_iter<T: AsValue, const N: usize>(
            iter: impl IntoIterator<Item: AsValue>,
        ) -> Result<[T; N]> {
            iter.into_iter()
                .map(|v| T::decode_value(v.as_value()))
                .collect::<Result<Vec<_>>>()?
                .try_into()
                .map_err(|v: Vec<T>| {
                    anyhow!(
                        "Expected array of length {N}, got {} elements ({})",
                        v.len(),
                        any::type_name::<[T; N]>()
                    )
                })
        }
        match value {
            Value::Varchar(Some(v), ..)
                if matches!(T::as_empty_value(), Value::Char(..)) && v.chars().count() == N =>
            {
                convert_iter(v.chars())
            }
            Value::List(Some(v), ..) | Value::Array(Some(v), ..) if v.len() == N => convert_iter(v),
            Value::Json(Some(serde_json::Value::Array(v))) if v.len() == N => convert_iter(v),
            Value::Unknown(Some(v)) => <Self as AsValue>::parse(v),
            _ => Err(anyhow!(
                "Cannot convert {value:?} to array {}",
                any::type_name::<Self>()
            )),
        }
    }
}

impl<'r, T, const N: usize> AsValue for &'r [T; N]
where
    &'r T: AsValue,
{
    fn as_empty_value() -> ValueOwned {
        Value::Array(
            None,
            Box::new(CollectionType {
                element: <&'r T>::as_empty_value(),
                len: N as u32,
            }),
        )
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Array(
            Some(self.iter().map(AsValue::as_value).collect()),
            Box::new(CollectionType {
                element: <&'r T>::as_empty_value(),
                len: N as u32,
            }),
        )
    }
}

macro_rules! impl_as_value {
    (@reference $source:ty) => {
        impl<'r, T> AsValue for &'r $source where &'r T: AsValue {
            fn as_empty_value() -> ValueOwned {
                Value::List(
                    None,
                    Box::new(CollectionType { element: <&'r T>::as_empty_value(), len: 0 }),
                )
            }
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                Value::List(
                    Some(self.iter().map(AsValue::as_value).collect()),
                    Box::new(CollectionType { element: <&'r T>::as_empty_value(), len: 0 }),
                )
            }
        }
    };
    ($source:ident) => {
        impl<T: AsValue> AsValue for $source<T> {
            fn as_empty_value() -> ValueOwned {
                Value::List(
                    None,
                    Box::new(CollectionType { element: T::as_empty_value(), len: 0 }),
                )
            }
            fn as_value<'a>(self) -> Value<'a>
            where
                Self: 'a,
            {
                Value::List(
                    Some(self.into_iter().map(AsValue::as_value).collect()),
                    Box::new(CollectionType { element: T::as_empty_value(), len: 0 }),
                )
            }
            fn decode_value(value: impl AsValue) -> Result<Self> {
                let value = value.as_value();
                match value {
                    Value::List(None, ..) => Ok(Default::default()),
                    Value::List(Some(v), ..) | Value::Array(Some(v), ..) => {
                        v.into_iter().map(T::decode_value).collect()
                    }
                    Value::Json(Some(serde_json::Value::Array(v)), ..) => {
                        v.into_iter().map(T::decode_value).collect()
                    }
                    _ => Err(anyhow!(
                        "Cannot convert {value:?} to {}",
                        any::type_name::<Self>(),
                    )),
                }
            }
        }
        impl_as_value!(@reference $source<T>);
    };
}
impl_as_value!(Vec);
impl_as_value!(VecDeque);
impl_as_value!(LinkedList);
impl_as_value!(@reference [T]);

macro_rules! impl_as_value {
    ($source:ident, $($key_trait:ident),+) => {
        impl<K: AsValue $(+ $key_trait)+, V: AsValue> AsValue for $source<K, V> {
            fn as_empty_value() -> ValueOwned {
                Value::Map(
                    None,
                    Box::new(MapType {
                        key: K::as_empty_value(),
                        value: V::as_empty_value(),
                    }),
                )
            }
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                Value::Map(
                    Some(Box::new(
                        self.into_iter()
                            .map(|(k, v)| (k.as_value(), v.as_value()))
                            .collect(),
                    )),
                    Box::new(MapType {
                        key: K::as_empty_value(),
                        value: V::as_empty_value(),
                    }),
                )
            }
            fn decode_value(value: impl AsValue) -> Result<Self> {
                let value = value.as_value();
                match value {
                    Value::Map(None, ..) => Ok(Default::default()),
                    Value::Map(Some(v), ..) => v
                        .into_iter()
                        .map(|(k, v)| Ok((K::decode_value(k)?, V::decode_value(v)?)))
                        .collect(),
                    Value::Json(Some(serde_json::Value::Object(v)), ..) => v
                        .into_iter()
                        .map(|(k, v)| Ok((K::decode_value(k)?, V::decode_value(v)?)))
                        .collect(),
                    _ => Err(anyhow!(
                        "Cannot convert {value:?} to {}",
                        any::type_name::<Self>(),
                    )),
                }
            }
        }
        impl<'r, K, V> AsValue for &'r $source<K, V>
        where
            &'r K: AsValue,
            &'r V: AsValue,
        {
            fn as_empty_value() -> ValueOwned {
                Value::Map(
                    None,
                    Box::new(MapType {
                        key: <&'r K>::as_empty_value(),
                        value: <&'r V>::as_empty_value(),
                    }),
                )
            }
            fn as_value<'a>(self) -> Value<'a> where Self: 'a {
                Value::Map(
                    Some(Box::new(
                        self.iter().map(|(k, v)| (k.as_value(), v.as_value())).collect(),
                    )),
                    Box::new(MapType {
                        key: <&'r K>::as_empty_value(),
                        value: <&'r V>::as_empty_value(),
                    }),
                )
            }
        }
    }
}
impl_as_value!(BTreeMap, Ord);
impl_as_value!(HashMap, Eq, Hash);

impl AsValue for Cow<'_, str> {
    #[inline(always)]
    fn as_empty_value() -> ValueOwned {
        Value::Varchar(None)
    }
    #[inline(always)]
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Varchar(Some(self))
    }
    #[inline(always)]
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        String::decode_value(value).map(Into::into)
    }
    fn parse(input: impl AsRef<str>) -> Result<Self>
    where
        Self: Sized,
    {
        <String as AsValue>::parse(input).map(Into::into)
    }
}

impl AsValue for &Cow<'_, str> {
    fn as_empty_value() -> ValueOwned {
        <Cow<'_, str>>::as_empty_value()
    }
    #[inline(always)]
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Varchar(Some(Cow::Borrowed(self)))
    }
}

impl AsValue for Cow<'_, Value<'_>> {
    fn as_empty_value() -> ValueOwned {
        Value::Null
    }
    #[inline(always)]
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        match self {
            Cow::Owned(value) => value,
            Cow::Borrowed(value) => value.as_value(),
        }
    }
    #[inline(always)]
    fn decode_value(value: impl AsValue) -> Result<Self> {
        Ok(Cow::Owned(value.as_value().into_owned()))
    }
}

impl AsValue for &Cow<'_, Value<'_>> {
    fn as_empty_value() -> ValueOwned {
        <Cow<'_, Value<'_>>>::as_empty_value()
    }
    #[inline(always)]
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        self.as_ref().as_value()
    }
}

impl<T: AsValue> AsValue for Option<T> {
    #[inline(always)]
    fn as_empty_value() -> ValueOwned {
        T::as_empty_value()
    }
    #[inline(always)]
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        match self {
            Some(v) => v.as_value(),
            None => T::as_empty_value(),
        }
    }
    #[inline(always)]
    fn decode_value(value: impl AsValue) -> Result<Self> {
        match value.as_value() {
            v @ Value::Null => {
                // Avoid an opaque Value::drop call for simple values that don't allocate memory.
                mem::forget(v);
                Ok(None)
            }
            v => {
                // Compare against `T::as_empty_value()`'s constant discriminant so LLVM
                // constant-folds `v.is_null()` to `T`'s single variant instead of a
                // 28-entry jump table, materializing `other` only on the fallback path.
                let empty = T::as_empty_value();
                let same = mem::discriminant(&v) == mem::discriminant(&empty);
                let drop_empty = matches!(
                    empty,
                    Value::Array(..)
                        | Value::List(..)
                        | Value::Map(..)
                        | Value::Struct(..)
                        | Value::Json(..)
                );
                if !drop_empty {
                    // Scalar empty values own no heap data. Forgetting elides drop glue.
                    mem::forget(empty);
                }
                if same {
                    if v.is_null() {
                        if !drop_empty {
                            mem::forget(v);
                        }
                        Ok(None)
                    } else {
                        <T as AsValue>::decode_value(v).map(Some)
                    }
                } else {
                    let mut other = v;
                    let res = fallback(&mut other);
                    // Return `Option<Result<T>>` instead of `Result<Option<T>>` so the fallback call does not
                    // share `decode_value`'s `sret` slot, and take `&mut Value` so `v` stays in registers.
                    #[inline(never)]
                    fn fallback<T: AsValue>(value: &mut Value<'_>) -> Option<Result<T>> {
                        let value = mem::take(value);
                        (!value.is_null()).then(|| <T as AsValue>::decode_value(value))
                    }
                    mem::forget(other);
                    res.transpose()
                }
            }
        }
    }
    fn parse(input: impl AsRef<str>) -> Result<Self>
    where
        Self: Sized,
    {
        let mut value = input.as_ref();
        let result = consume_while(&mut value, |v| v.is_alphanumeric() || *v == '_');
        if result.eq_ignore_ascii_case("null") {
            return Ok(None);
        };
        T::parse(input).map(Some)
    }
}

impl<'r, T> AsValue for &'r Option<T>
where
    &'r T: AsValue,
{
    fn as_empty_value() -> ValueOwned {
        <&'r T>::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        match self {
            Some(value) => value.as_value(),
            None => <&'r T>::as_empty_value(),
        }
    }
}

// TODO: Use the macro below once box_into_inner is stabilized
impl<T: AsValue> AsValue for Box<T> {
    fn as_empty_value() -> ValueOwned {
        T::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        (*self).as_value()
    }
    fn decode_value(value: impl AsValue) -> Result<Self> {
        Ok(Self::new(<T as AsValue>::decode_value(value)?))
    }
    fn parse(input: impl AsRef<str>) -> Result<Self>
    where
        Self: Sized,
    {
        T::parse(input).map(Self::new)
    }
}

impl<'r, T> AsValue for &'r Box<T>
where
    &'r T: AsValue,
{
    fn as_empty_value() -> ValueOwned {
        <&'r T>::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        self.as_ref().as_value()
    }
}

macro_rules! impl_as_value {
    ($source:ident) => {
        impl<T: AsValue> AsValue for $source<T> {
            fn as_empty_value() -> ValueOwned {
                T::as_empty_value()
            }
            fn as_value<'a>(self) -> Value<'a>
            where
                Self: 'a,
            {
                $source::<T>::into_inner(self).as_value()
            }
            fn decode_value(value: impl AsValue) -> Result<Self> {
                Ok($source::new(<T as AsValue>::decode_value(value)?))
            }
        }
    };
}
impl_as_value!(Cell);

impl<T: AsValue + Copy> AsValue for &Cell<T> {
    fn as_empty_value() -> ValueOwned {
        T::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        self.get().as_value()
    }
}

impl_as_value!(RefCell);

impl<T> AsValue for &RefCell<T>
where
    for<'r> &'r T: AsValue,
{
    fn as_empty_value() -> ValueOwned {
        <&T>::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        match self.try_borrow() {
            // A borrow of the guarded data must not escape the guard.
            Ok(borrowed) => (&*borrowed).as_value().into_owned(),
            Err(_) => {
                log::error!("RefCell is already mutably borrowed while converting to a Value");
                Value::Null
            }
        }
    }
}

impl<T: AsValue> AsValue for RwLock<T> {
    fn as_empty_value() -> ValueOwned {
        T::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        self.into_inner()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_value()
    }
    fn decode_value(value: impl AsValue) -> Result<Self> {
        Ok(RwLock::new(<T as AsValue>::decode_value(value)?))
    }
    fn parse(input: impl AsRef<str>) -> Result<Self>
    where
        Self: Sized,
    {
        T::parse(input).map(Self::new)
    }
}

impl<T> AsValue for &RwLock<T>
where
    for<'r> &'r T: AsValue,
{
    fn as_empty_value() -> ValueOwned {
        <&T>::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        (&*self.read().unwrap_or_else(|poisoned| poisoned.into_inner()))
            .as_value()
            .into_owned()
    }
}

macro_rules! impl_as_value {
    ($source:ident) => {
        impl<T: AsValue + ToOwned<Owned = impl AsValue>> AsValue for $source<T> {
            fn as_empty_value() -> ValueOwned {
                T::as_empty_value()
            }
            fn as_value<'a>(self) -> Value<'a>
            where
                Self: 'a,
            {
                $source::try_unwrap(self)
                    .map(|v| v.as_value())
                    .unwrap_or_else(|v| v.as_ref().to_owned().as_value().into_owned())
            }
            fn decode_value(value: impl AsValue) -> Result<Self> {
                Ok($source::new(<T as AsValue>::decode_value(value)?))
            }
            fn parse(input: impl AsRef<str>) -> Result<Self>
            where
                Self: Sized,
            {
                T::parse(input).map(Self::new)
            }
        }
        impl<'r, T> AsValue for &'r $source<T>
        where
            &'r T: AsValue,
        {
            fn as_empty_value() -> ValueOwned {
                <&'r T>::as_empty_value()
            }
            fn as_value<'a>(self) -> Value<'a>
            where
                Self: 'a,
            {
                self.as_ref().as_value()
            }
        }
    };
}
impl_as_value!(Arc);
impl_as_value!(Rc);

impl AsValue for serde_json::Value {
    fn as_empty_value() -> ValueOwned {
        Value::Json(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Json(Some(self))
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        match value.as_value() {
            Value::Varchar(Some(v)) => {
                serde_json::from_str(&v).context("While parsing JSON from Value::Varchar")
            }
            Value::Blob(Some(v)) => {
                serde_json::from_slice(&v).context("While parsing JSON from Value::Blob")
            }
            value => Self::try_from(value),
        }
    }
}

impl AsValue for &serde_json::Value {
    fn as_empty_value() -> ValueOwned {
        serde_json::Value::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        Value::Json(Some(self.clone()))
    }
}

impl<'r, T: ?Sized> AsValue for &&'r T
where
    &'r T: AsValue,
{
    fn as_empty_value() -> ValueOwned {
        <&'r T>::as_empty_value()
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        (*self).as_value()
    }
}
