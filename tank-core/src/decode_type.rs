use crate::{CollectionType, MapType, TypeDecoded, Value, matches_path};
use quote::ToTokens;
use std::mem;
use syn::{
    Error, Expr, ExprLit, GenericArgument, Lit, PathArguments, Result, Type, TypeArray, TypePath,
    TypeSlice,
};

#[doc(hidden)]
pub fn decode_type(ty: &Type) -> Result<TypeDecoded> {
    let mut nullable = false;
    let data_type = 'data_type: {
        if let Type::Path(TypePath { path, .. }) = ty {
            if let Some(ident) = path.get_ident() {
                if ident == "bool" {
                    break 'data_type Value::Boolean(None);
                } else if ident == "i8" {
                    break 'data_type Value::Int8(None);
                } else if ident == "i16" {
                    break 'data_type Value::Int16(None);
                } else if ident == "i32" {
                    break 'data_type Value::Int32(None);
                } else if ident == "i64" {
                    break 'data_type Value::Int64(None);
                } else if ident == "i128" {
                    break 'data_type Value::Int128(None);
                } else if ident == "u8" {
                    break 'data_type Value::UInt8(None);
                } else if ident == "u16" {
                    break 'data_type Value::UInt16(None);
                } else if ident == "u32" {
                    break 'data_type Value::UInt32(None);
                } else if ident == "u64" {
                    break 'data_type Value::UInt64(None);
                } else if ident == "u128" {
                    break 'data_type Value::UInt128(None);
                } else if ident == "isize" {
                    break 'data_type if mem::size_of::<isize>() == mem::size_of::<i32>() {
                        Value::Int32(None)
                    } else {
                        Value::Int64(None)
                    };
                } else if ident == "usize" {
                    break 'data_type if mem::size_of::<usize>() == mem::size_of::<u32>() {
                        Value::UInt32(None)
                    } else {
                        Value::UInt64(None)
                    };
                } else if ident == "f32" {
                    break 'data_type Value::Float32(None);
                } else if ident == "f64" {
                    break 'data_type Value::Float64(None);
                } else if ident == "char" {
                    break 'data_type Value::Char(None);
                } else if ident == "str" {
                    break 'data_type Value::Varchar(None);
                }
            }
            if matches_path(path, &["std", "num", "NonZeroI8"]) {
                break 'data_type Value::Int8(None);
            } else if matches_path(path, &["std", "num", "NonZeroI16"]) {
                break 'data_type Value::Int16(None);
            } else if matches_path(path, &["std", "num", "NonZeroI32"]) {
                break 'data_type Value::Int32(None);
            } else if matches_path(path, &["std", "num", "NonZeroI64"]) {
                break 'data_type Value::Int64(None);
            } else if matches_path(path, &["std", "num", "NonZeroI128"]) {
                break 'data_type Value::Int128(None);
            } else if matches_path(path, &["std", "num", "NonZeroIsize"]) {
                break 'data_type if mem::size_of::<isize>() == mem::size_of::<i32>() {
                    Value::Int32(None)
                } else {
                    Value::Int64(None)
                };
            } else if matches_path(path, &["std", "num", "NonZeroU8"]) {
                break 'data_type Value::UInt8(None);
            } else if matches_path(path, &["std", "num", "NonZeroU16"]) {
                break 'data_type Value::UInt16(None);
            } else if matches_path(path, &["std", "num", "NonZeroU32"]) {
                break 'data_type Value::UInt32(None);
            } else if matches_path(path, &["std", "num", "NonZeroU64"]) {
                break 'data_type Value::UInt64(None);
            } else if matches_path(path, &["std", "num", "NonZeroU128"]) {
                break 'data_type Value::UInt128(None);
            } else if matches_path(path, &["std", "num", "NonZeroUsize"]) {
                break 'data_type if mem::size_of::<usize>() == mem::size_of::<u32>() {
                    Value::UInt32(None)
                } else {
                    Value::UInt64(None)
                };
            } else if matches_path(path, &["rust_decimal", "Decimal"]) {
                break 'data_type Value::Decimal(None, 0, 0);
            } else if matches_path(path, &["tank", "FixedDecimal"]) {
                let Some(PathArguments::AngleBracketed(arguments)) =
                    path.segments.last().map(|s| &s.arguments)
                else {
                    return Err(Error::new_spanned(
                        path,
                        format!("`{}` must have 2 generic arguments", path.to_token_stream()),
                    ));
                };
                let ws = arguments
                    .args
                    .iter()
                    .map(|arg| match arg {
                        GenericArgument::Const(Expr::Lit(ExprLit {
                            lit: Lit::Int(v), ..
                        })) => v.base10_parse::<u8>(),
                        _ => Err(Error::new_spanned(
                            arg,
                            format!(
                                "`{}` generic arguments must be integer literals",
                                path.to_token_stream()
                            ),
                        )),
                    })
                    .collect::<Result<Vec<_>>>()?;
                let [width, scale] = ws.as_slice() else {
                    return Err(Error::new_spanned(
                        arguments,
                        format!("`{}` must have 2 generic arguments", path.to_token_stream()),
                    ));
                };
                break 'data_type Value::Decimal(None, *width, *scale);
            } else if matches_path(path, &["std", "string", "String"]) {
                break 'data_type Value::Varchar(None);
            } else if matches_path(path, &["time", "Time"])
                || matches_path(path, &["chrono", "NaiveTime"])
            {
                break 'data_type Value::Time(None);
            } else if matches_path(path, &["time", "Date"])
                || matches_path(path, &["chrono", "NaiveDate"])
            {
                break 'data_type Value::Date(None);
            } else if matches_path(path, &["time", "PrimitiveDateTime"])
                || matches_path(path, &["time", "UtcDateTime"])
                || matches_path(path, &["chrono", "NaiveDateTime"])
            {
                break 'data_type Value::Timestamp(None);
            } else if matches_path(path, &["time", "OffsetDateTime"])
                || matches_path(path, &["chrono", "DateTime"])
            {
                break 'data_type Value::TimestampWithTimezone(None);
            } else if matches_path(path, &["std", "time", "Duration"])
                || matches_path(path, &["tank", "Interval"])
            {
                break 'data_type Value::Interval(None);
            } else if matches_path(path, &["uuid", "Uuid"]) {
                break 'data_type Value::Uuid(None);
            } else if matches_path(path, &["std", "net", "IpAddr"]) {
                break 'data_type Value::IpAddr(None);
            } else {
                let is_option = matches_path(path, &["std", "option", "Option"]);
                let is_cow = matches_path(path, &["std", "borrow", "Cow"]);
                let is_list = matches_path(path, &["std", "vec", "Vec"])
                    || matches_path(path, &["std", "collections", "VecDeque"])
                    || matches_path(path, &["std", "collections", "LinkedList"]);
                let is_map = matches_path(path, &["std", "collections", "HashMap"])
                    || matches_path(path, &["std", "collections", "BTreeMap"]);
                let is_wrapper = is_option
                    || is_cow
                    || matches_path(path, &["std", "boxed", "Box"])
                    || matches_path(path, &["std", "cell", "Cell"])
                    || matches_path(path, &["std", "cell", "RefCell"])
                    || matches_path(path, &["std", "rc", "Rc"])
                    || matches_path(path, &["std", "sync", "Arc"])
                    || matches_path(path, &["std", "sync", "RwLock"]);
                if is_wrapper || is_list || is_map {
                    let Some(PathArguments::AngleBracketed(bracketed)) =
                        path.segments.last().map(|s| &s.arguments)
                    else {
                        return Err(Error::new_spanned(
                            path,
                            format!("`{}` must have a generic argument", path.to_token_stream()),
                        ));
                    };
                    let mut args = bracketed.args.iter();
                    let generic_arg = if is_cow { args.nth(1) } else { args.next() };
                    let Some(generic_arg) = generic_arg else {
                        return Err(Error::new_spanned(
                            bracketed,
                            format!(
                                "`{}` is missing a generic type argument",
                                path.to_token_stream()
                            ),
                        ));
                    };
                    let GenericArgument::Type(generic_type) = generic_arg else {
                        return Err(Error::new_spanned(
                            generic_arg,
                            format!(
                                "`{}` must have a type as its generic argument",
                                path.to_token_stream()
                            ),
                        ));
                    };
                    let first_type = decode_type(generic_type)?;
                    if is_wrapper {
                        nullable = is_option || first_type.nullable;
                        break 'data_type first_type.value;
                    } else if is_list {
                        break 'data_type Value::List(
                            None,
                            Box::new(CollectionType {
                                element: first_type.value,
                                len: 0,
                            }),
                        );
                    } else if is_map {
                        let Some(second_arg) = args.next() else {
                            return Err(Error::new_spanned(
                                bracketed,
                                format!(
                                    "Type `{}` must have at least two generic arguments",
                                    path.to_token_stream()
                                ),
                            ));
                        };
                        let GenericArgument::Type(second_type) = second_arg else {
                            return Err(Error::new_spanned(
                                second_arg,
                                format!(
                                    "Type `{}` must have a type as the second generic argument",
                                    path.to_token_stream()
                                ),
                            ));
                        };
                        let second_type = decode_type(second_type)?;
                        break 'data_type Value::Map(
                            None,
                            Box::new(MapType {
                                key: first_type.value,
                                value: second_type.value,
                            }),
                        );
                    }
                }
            }
            Value::Unknown(None)
        } else if let Type::Array(TypeArray { elem, len, .. }) = ty {
            let Expr::Lit(ExprLit {
                lit: Lit::Int(len), ..
            }) = len
            else {
                return Err(Error::new_spanned(
                    len,
                    format!(
                        "Expected an integer literal array length in `{}`",
                        ty.to_token_stream()
                    ),
                ));
            };
            break 'data_type Value::Array(
                None,
                Box::new(CollectionType {
                    element: decode_type(elem)?.value,
                    len: len.base10_parse()?,
                }),
            );
        } else if let Type::Slice(TypeSlice { elem, .. }) = ty {
            let element_type = decode_type(elem)?;
            if matches!(
                element_type,
                TypeDecoded {
                    value: Value::UInt8(..),
                    nullable: false,
                }
            ) {
                break 'data_type Value::Blob(None);
            }
            break 'data_type Value::List(
                None,
                Box::new(CollectionType {
                    element: element_type.value,
                    len: 0,
                }),
            );
        } else {
            return Err(Error::new_spanned(
                ty,
                format!("Unexpected type `{}`", ty.to_token_stream()),
            ));
        }
    };
    Ok(TypeDecoded {
        value: data_type,
        nullable,
    })
}
