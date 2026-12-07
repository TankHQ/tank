#[cfg(test)]
mod tests {
    use rust_decimal::Decimal;
    use std::{
        borrow::Cow,
        collections::{HashMap, HashSet, hash_map::DefaultHasher},
        hash::{Hash, Hasher},
    };
    use tank::{
        AsValue, CollectionType, Interval, MapType, StructType, TableRef, Value, ValueOwned,
    };
    use time::Month;
    use uuid::Uuid;

    #[test]
    fn value_is_null() {
        assert!(Value::Null.is_null());
        assert!(Value::Boolean(None).is_null());
        assert!(Value::Int8(None).is_null());
        assert!(Value::Int16(None).is_null());
        assert!(Value::Int32(None).is_null());
        assert!(Value::Int64(None).is_null());
        assert!(Value::Int128(None).is_null());
        assert!(Value::UInt8(None).is_null());
        assert!(Value::UInt16(None).is_null());
        assert!(Value::UInt32(None).is_null());
        assert!(Value::UInt64(None).is_null());
        assert!(Value::UInt128(None).is_null());
        assert!(Value::Float32(None).is_null());
        assert!(Value::Float64(None).is_null());
        assert!(Value::Decimal(None, 0, 0).is_null());
        assert!(Value::Char(None).is_null());
        assert!(Value::Varchar(None).is_null());
        assert!(Value::Blob(None).is_null());
        assert!(Value::Date(None).is_null());
        assert!(Value::Time(None).is_null());
        assert!(Value::Timestamp(None).is_null());
        assert!(Value::TimestampWithTimezone(None).is_null());
        assert!(Value::Interval(None).is_null());
        assert!(Value::Uuid(None).is_null());
        assert!(
            Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 3
                })
            )
            .is_null()
        );
        assert!(
            Value::List(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 0
                })
            )
            .is_null()
        );
        assert!(
            Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            )
            .is_null()
        );
        assert!(Value::Json(None).is_null());
        assert!(Value::Json(Some(serde_json::Value::Null)).is_null());
        assert!(
            Value::Struct(
                None,
                Box::new(StructType {
                    fields: vec![],
                    name: TableRef::new("t".into())
                })
            )
            .is_null()
        );
        assert!(Value::Unknown(None).is_null());

        assert!(!Value::Boolean(Some(false)).is_null());
        assert!(!Value::Int32(Some(0)).is_null());
        assert!(!Value::Varchar(Some("".into())).is_null());
        assert!(!Value::Json(Some(serde_json::json!(42))).is_null());
    }

    #[test]
    fn value_as_null() {
        assert!(Value::Null.as_null().is_null());
        assert_eq!(Value::Boolean(Some(true)).as_null(), Value::Boolean(None));
        assert_eq!(Value::Int8(Some(5)).as_null(), Value::Int8(None));
        assert_eq!(Value::Int16(Some(5)).as_null(), Value::Int16(None));
        assert_eq!(Value::Int32(Some(5)).as_null(), Value::Int32(None));
        assert_eq!(Value::Int64(Some(5)).as_null(), Value::Int64(None));
        assert_eq!(
            Value::Int128(Some(Box::new(5))).as_null(),
            Value::Int128(None)
        );
        assert_eq!(Value::UInt8(Some(5)).as_null(), Value::UInt8(None));
        assert_eq!(Value::UInt16(Some(5)).as_null(), Value::UInt16(None));
        assert_eq!(Value::UInt32(Some(5)).as_null(), Value::UInt32(None));
        assert_eq!(Value::UInt64(Some(5)).as_null(), Value::UInt64(None));
        assert_eq!(
            Value::UInt128(Some(Box::new(5))).as_null(),
            Value::UInt128(None)
        );
        assert_eq!(Value::Float32(Some(1.0)).as_null(), Value::Float32(None));
        assert_eq!(Value::Float64(Some(1.0)).as_null(), Value::Float64(None));
        assert_eq!(
            Value::Decimal(Some(Decimal::from(10)), 10, 2).as_null(),
            Value::Decimal(None, 10, 2)
        );
        assert_eq!(Value::Char(Some('x')).as_null(), Value::Char(None));
        assert_eq!(
            Value::Varchar(Some("hi".into())).as_null(),
            Value::Varchar(None)
        );
        assert_eq!(
            Value::Blob(Some(vec![1, 2].into())).as_null(),
            Value::Blob(None)
        );
        assert_eq!(
            Value::Date(Some(
                time::Date::from_calendar_date(2025, Month::January, 1).unwrap()
            ))
            .as_null(),
            Value::Date(None)
        );
        assert_eq!(
            Value::Time(Some(time::Time::from_hms(0, 0, 0).unwrap())).as_null(),
            Value::Time(None)
        );
        assert_eq!(
            Value::Timestamp(Some(time::PrimitiveDateTime::new(
                time::Date::from_calendar_date(2025, Month::January, 1).unwrap(),
                time::Time::from_hms(0, 0, 0).unwrap(),
            )))
            .as_null(),
            Value::Timestamp(None)
        );
        assert_eq!(
            Value::TimestampWithTimezone(Some(time::OffsetDateTime::now_utc())).as_null(),
            Value::TimestampWithTimezone(None)
        );
        assert_eq!(
            Value::Interval(Some(Interval::from_days(1))).as_null(),
            Value::Interval(None)
        );
        assert_eq!(Value::Uuid(Some(Uuid::nil())).as_null(), Value::Uuid(None));
        assert_eq!(
            Value::Array(
                Some(vec![Value::Int32(Some(1))].into()),
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 1
                })
            )
            .as_null(),
            Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 1
                })
            )
        );
        assert_eq!(
            Value::List(
                Some(vec![].into()),
                Box::new(CollectionType {
                    element: Value::Boolean(None),
                    len: 0
                })
            )
            .as_null(),
            Value::List(
                None,
                Box::new(CollectionType {
                    element: Value::Boolean(None),
                    len: 0
                })
            )
        );
        assert_eq!(
            Value::Map(
                Some(HashMap::new().into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            )
            .as_null(),
            Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            )
        );
        assert_eq!(
            Value::Json(Some(serde_json::json!({"a": 1}))).as_null(),
            Value::Json(None)
        );
        assert_eq!(
            Value::Struct(
                Some(vec![("id".into(), 1_i32.as_value())].into()),
                Box::new(StructType {
                    fields: vec![("id".into(), i32::as_empty_value())],
                    name: TableRef::new("t".into())
                })
            )
            .as_null(),
            Value::Struct(
                None,
                Box::new(StructType {
                    fields: vec![("id".into(), i32::as_empty_value())],
                    name: TableRef::new("t".into())
                })
            )
        );
        assert!(Value::Unknown(Some("x".into())).as_null().is_null());
    }

    #[test]
    fn value_is_scalar() {
        assert!(Value::Boolean(Some(true)).is_scalar());
        assert!(Value::Int8(Some(1)).is_scalar());
        assert!(Value::Int16(Some(1)).is_scalar());
        assert!(Value::Int32(Some(1)).is_scalar());
        assert!(Value::Int64(Some(1)).is_scalar());
        assert!(Value::Int128(Some(Box::new(1))).is_scalar());
        assert!(Value::UInt8(Some(1)).is_scalar());
        assert!(Value::UInt16(Some(1)).is_scalar());
        assert!(Value::UInt32(Some(1)).is_scalar());
        assert!(Value::UInt64(Some(1)).is_scalar());
        assert!(Value::UInt128(Some(Box::new(1))).is_scalar());
        assert!(Value::Float32(Some(1.0)).is_scalar());
        assert!(Value::Float64(Some(1.0)).is_scalar());
        assert!(Value::Decimal(Some(Decimal::from(1)), 0, 0).is_scalar());
        assert!(Value::Char(Some('a')).is_scalar());
        assert!(Value::Varchar(Some("x".into())).is_scalar());
        assert!(Value::Blob(Some(vec![].into())).is_scalar());
        assert!(Value::Date(None).is_scalar());
        assert!(Value::Time(None).is_scalar());
        assert!(Value::Timestamp(None).is_scalar());
        assert!(Value::TimestampWithTimezone(None).is_scalar());
        assert!(Value::Interval(None).is_scalar());
        assert!(Value::Uuid(None).is_scalar());
        assert!(Value::Unknown(None).is_scalar());

        assert!(!Value::Null.is_scalar());
        assert!(
            !Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 1
                })
            )
            .is_scalar()
        );
        assert!(
            !Value::List(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 0
                })
            )
            .is_scalar()
        );
        assert!(
            !Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            )
            .is_scalar()
        );
        assert!(!Value::Json(None).is_scalar());
        assert!(
            !Value::Struct(
                None,
                Box::new(StructType {
                    fields: vec![],
                    name: TableRef::new("t".into())
                })
            )
            .is_scalar()
        );
    }

    #[test]
    fn value_same_type() {
        assert!(Value::Int32(Some(1)).same_type(&Value::Int32(Some(99))));
        assert!(Value::Int32(Some(1)).same_type(&Value::Int32(None)));
        assert!(!Value::Int32(Some(1)).same_type(&Value::Int64(Some(1))));

        assert!(Value::Decimal(None, 10, 2).same_type(&Value::Decimal(None, 10, 2)));
        assert!(Value::Decimal(None, 0, 2).same_type(&Value::Decimal(None, 10, 2)));
        assert!(Value::Decimal(None, 10, 0).same_type(&Value::Decimal(None, 10, 2)));
        assert!(!Value::Decimal(None, 10, 2).same_type(&Value::Decimal(None, 8, 2)));
        assert!(!Value::Decimal(None, 10, 2).same_type(&Value::Decimal(None, 10, 3)));

        assert!(
            Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 5
                })
            )
            .same_type(&Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 5
                })
            ))
        );
        assert!(
            !Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 5
                })
            )
            .same_type(&Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 3
                })
            ))
        );
        assert!(
            !Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 5
                })
            )
            .same_type(&Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int64(None),
                    len: 5
                })
            ))
        );

        assert!(
            Value::List(
                None,
                Box::new(CollectionType {
                    element: Value::Varchar(None),
                    len: 0
                })
            )
            .same_type(&Value::List(
                None,
                Box::new(CollectionType {
                    element: Value::Varchar(None),
                    len: 0
                })
            ))
        );
        assert!(
            !Value::List(
                None,
                Box::new(CollectionType {
                    element: Value::Varchar(None),
                    len: 0
                })
            )
            .same_type(&Value::List(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 0
                })
            ))
        );

        assert!(
            Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            )
            .same_type(&Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ))
        );
        assert!(
            !Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            )
            .same_type(&Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Int32(None),
                    value: Value::Int32(None)
                })
            ))
        );

        let struct_type = |name: &'static str, fields: Vec<(String, ValueOwned)>| {
            Value::Struct(
                None,
                Box::new(StructType {
                    fields,
                    name: TableRef::new(Cow::Borrowed(name)),
                }),
            )
        };
        let base = struct_type("t", vec![("a".into(), Value::Int32(None))]);
        assert!(base.same_type(&struct_type("t", vec![("a".into(), Value::Int32(Some(1)))])));
        assert!(!base.same_type(&struct_type("u", vec![("a".into(), Value::Int32(None))])));
        assert!(!base.same_type(&struct_type("t", vec![])));
        assert!(!base.same_type(&struct_type("t", vec![("b".into(), Value::Int32(None))])));
        assert!(!base.same_type(&struct_type("t", vec![("a".into(), Value::Int64(None))])));
    }

    #[test]
    fn value_try_as() {
        let v = Value::Int32(Some(42));
        assert_eq!(v.clone().try_as(&Value::Int32(None)).unwrap(), v);
        assert_eq!(
            Value::Int32(Some(1)).try_as(&Value::Boolean(None)).unwrap(),
            Value::Boolean(Some(true))
        );
        assert_eq!(
            Value::Int32(Some(42)).try_as(&Value::Int8(None)).unwrap(),
            Value::Int8(Some(42))
        );
        assert_eq!(
            Value::Int8(Some(10)).try_as(&Value::Int16(None)).unwrap(),
            Value::Int16(Some(10))
        );
        assert_eq!(
            Value::Int16(Some(100)).try_as(&Value::Int32(None)).unwrap(),
            Value::Int32(Some(100))
        );
        assert_eq!(
            Value::Int32(Some(1000))
                .try_as(&Value::Int64(None))
                .unwrap(),
            Value::Int64(Some(1000))
        );
        assert_eq!(
            Value::Int64(Some(10000))
                .try_as(&Value::Int128(None))
                .unwrap(),
            Value::Int128(Some(Box::new(10000)))
        );
        assert_eq!(
            Value::Int32(Some(5)).try_as(&Value::UInt8(None)).unwrap(),
            Value::UInt8(Some(5))
        );
        assert_eq!(
            Value::Int32(Some(5)).try_as(&Value::UInt16(None)).unwrap(),
            Value::UInt16(Some(5))
        );
        assert_eq!(
            Value::Int32(Some(5)).try_as(&Value::UInt32(None)).unwrap(),
            Value::UInt32(Some(5))
        );
        assert_eq!(
            Value::Int32(Some(5)).try_as(&Value::UInt64(None)).unwrap(),
            Value::UInt64(Some(5))
        );
        assert_eq!(
            Value::Int32(Some(5)).try_as(&Value::UInt128(None)).unwrap(),
            Value::UInt128(Some(Box::new(5)))
        );
        assert_eq!(
            Value::Float64(Some(5.0))
                .try_as(&Value::Float32(None))
                .unwrap(),
            Value::Float32(Some(5.0))
        );
        assert_eq!(
            Value::Float32(Some(5.0))
                .try_as(&Value::Float64(None))
                .unwrap(),
            Value::Float64(Some(5.0))
        );
        assert_eq!(
            Value::Int32(Some(5))
                .try_as(&Value::Decimal(None, 0, 0))
                .unwrap(),
            Value::Decimal(Some(Decimal::from(5)), 0, 0)
        );
        assert_eq!(
            Value::Char(Some('x'))
                .try_as(&Value::Varchar(None))
                .unwrap(),
            Value::Varchar(Some("x".into()))
        );

        assert!(Value::Int32(Some(5)).try_as(&Value::Json(None)).is_err());
        assert!(
            Value::Int32(Some(5))
                .try_as(&Value::Array(
                    None,
                    Box::new(CollectionType {
                        element: Value::Int32(None),
                        len: 1
                    })
                ))
                .is_err()
        );

        assert_eq!(
            Value::UInt8(Some(10)).try_as(&Value::UInt8(None)).unwrap(),
            Value::UInt8(Some(10))
        );
        assert_eq!(
            Value::UInt16(Some(20))
                .try_as(&Value::UInt16(None))
                .unwrap(),
            Value::UInt16(Some(20))
        );
        assert_eq!(
            Value::UInt32(Some(30))
                .try_as(&Value::UInt32(None))
                .unwrap(),
            Value::UInt32(Some(30))
        );
        assert_eq!(
            Value::UInt64(Some(40))
                .try_as(&Value::UInt64(None))
                .unwrap(),
            Value::UInt64(Some(40))
        );
        assert_eq!(
            Value::UInt128(Some(Box::new(50)))
                .try_as(&Value::UInt128(None))
                .unwrap(),
            Value::UInt128(Some(Box::new(50)))
        );
        assert_eq!(
            Value::Char(Some('z')).try_as(&Value::Char(None)).unwrap(),
            Value::Char(Some('z'))
        );
        assert_eq!(
            Value::Varchar(Some("hi".into()))
                .try_as(&Value::Varchar(None))
                .unwrap(),
            Value::Varchar(Some("hi".into()))
        );
        assert_eq!(
            Value::Blob(Some(vec![1, 2].into()))
                .try_as(&Value::Blob(None))
                .unwrap(),
            Value::Blob(Some(vec![1, 2].into()))
        );
        let d = time::Date::from_calendar_date(2024, time::Month::January, 1).unwrap();
        assert_eq!(
            Value::Date(Some(d)).try_as(&Value::Date(None)).unwrap(),
            Value::Date(Some(d))
        );
        let t = time::Time::from_hms(12, 30, 0).unwrap();
        assert_eq!(
            Value::Time(Some(t)).try_as(&Value::Time(None)).unwrap(),
            Value::Time(Some(t))
        );
        let ts = time::PrimitiveDateTime::new(d, t);
        assert_eq!(
            Value::Timestamp(Some(ts))
                .try_as(&Value::Timestamp(None))
                .unwrap(),
            Value::Timestamp(Some(ts))
        );
        let tstz = ts.assume_utc();
        assert_eq!(
            Value::TimestampWithTimezone(Some(tstz))
                .try_as(&Value::TimestampWithTimezone(None))
                .unwrap(),
            Value::TimestampWithTimezone(Some(tstz))
        );
        assert_eq!(
            Value::Interval(Some(Interval::from_days(5)))
                .try_as(&Value::Interval(None))
                .unwrap(),
            Value::Interval(Some(Interval::from_days(5)))
        );
        assert_eq!(
            Value::Uuid(Some(Uuid::nil()))
                .try_as(&Value::Uuid(None))
                .unwrap(),
            Value::Uuid(Some(Uuid::nil()))
        );

        assert!(Value::Int32(Some(1)).try_as(&Value::Char(None)).is_ok());
        assert!(
            Value::Varchar(Some("hi".into()))
                .try_as(&Value::Char(None))
                .is_err()
        );
        assert_eq!(
            Value::Int32(Some(5)).try_as(&Value::Varchar(None)).unwrap(),
            Value::Varchar(Some("5".into()))
        );
        assert!(
            Value::Varchar(Some("zz".into()))
                .try_as(&Value::Char(None))
                .is_err()
        );
        let d = time::Date::from_calendar_date(2024, time::Month::January, 1).unwrap();
        assert_eq!(
            Value::Timestamp(Some(time::PrimitiveDateTime::new(d, time::Time::MIDNIGHT)))
                .try_as(&Value::Date(None))
                .unwrap(),
            Value::Date(Some(d))
        );
        let t = time::Time::from_hms(1, 2, 3).unwrap();
        assert_eq!(
            t.as_value().try_as(&Value::Time(None)).unwrap(),
            Value::Time(Some(t))
        );
        assert!(
            Value::Date(Some(d))
                .try_as(&Value::Timestamp(None))
                .is_err()
        );
        assert_eq!(
            Value::Timestamp(Some(time::PrimitiveDateTime::new(d, t)))
                .try_as(&Value::TimestampWithTimezone(None))
                .unwrap(),
            Value::TimestampWithTimezone(Some(time::PrimitiveDateTime::new(d, t).assume_utc()))
        );
        assert_eq!(
            Value::Timestamp(Some(time::PrimitiveDateTime::new(d, t)))
                .try_as(&Value::Timestamp(None))
                .unwrap(),
            Value::Timestamp(Some(time::PrimitiveDateTime::new(d, t)))
        );
        assert!(
            Value::Interval(Some(Interval::from_secs(3600)))
                .try_as(&Value::Time(None))
                .is_ok()
        );
        assert!(
            Value::Varchar(Some("not uuid".into()))
                .try_as(&Value::Uuid(None))
                .is_err()
        );
        assert!(Value::Int32(Some(1)).try_as(&Value::Date(None)).is_err());
        assert_eq!(
            Value::Blob(Some(vec![1, 2].into()))
                .try_as(&Value::Blob(None))
                .unwrap(),
            Value::Blob(Some(vec![1, 2].into()))
        );
    }

    #[test]
    fn partial_eq_complex() {
        assert_eq!(
            Value::Float32(Some(f32::NAN)),
            Value::Float32(Some(f32::NAN))
        );
        assert_eq!(
            Value::Float64(Some(f64::NAN)),
            Value::Float64(Some(f64::NAN))
        );
        assert_ne!(
            Value::Decimal(Some(Decimal::from(1)), 10, 2),
            Value::Decimal(Some(Decimal::from(1)), 10, 3)
        );
        assert_ne!(
            Value::Decimal(Some(Decimal::from(1)), 10, 2),
            Value::Decimal(Some(Decimal::from(1)), 8, 2)
        );
        assert_eq!(
            Value::Unknown(Some("a".into())),
            Value::Unknown(Some("a".into()))
        );
        assert_ne!(Value::Int32(Some(1)), Value::Int64(Some(1)));
        assert_eq!(
            Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
            Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
        );
        let mut m = HashMap::new();
        m.insert(Value::Varchar(Some("k".into())), Value::Int32(Some(1)));
        assert_ne!(
            Value::Map(
                Some(HashMap::new().into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
            Value::Map(
                Some(m.into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
        );
        assert_eq!(
            Value::Map(
                Some(HashMap::new().into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
            Value::Map(
                Some(HashMap::new().into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
        );
        assert_ne!(
            Value::Map(
                Some(HashMap::new().into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
            Value::Map(
                None,
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
        );
        assert_eq!(
            Value::Struct(
                Some(vec![("a".into(), 1_i32.as_value())].into()),
                Box::new(StructType {
                    fields: vec![("a".into(), i32::as_empty_value())],
                    name: TableRef::new("t".into())
                })
            ),
            Value::Struct(
                Some(vec![("a".into(), 1_i32.as_value())].into()),
                Box::new(StructType {
                    fields: vec![("a".into(), i32::as_empty_value())],
                    name: TableRef::new("t".into())
                })
            ),
        );
        assert_ne!(
            Value::Struct(
                Some(vec![].into()),
                Box::new(StructType {
                    fields: vec![],
                    name: TableRef::new("t1".into())
                })
            ),
            Value::Struct(
                Some(vec![].into()),
                Box::new(StructType {
                    fields: vec![],
                    name: TableRef::new("t2".into())
                })
            ),
        );
        assert_eq!(Value::UInt8(Some(1)), Value::UInt8(Some(1)));
        assert_ne!(Value::UInt8(Some(1)), Value::UInt8(Some(2)));
        assert_eq!(Value::UInt16(Some(10)), Value::UInt16(Some(10)));
        assert_ne!(Value::UInt16(Some(10)), Value::UInt16(Some(20)));
        assert_eq!(Value::UInt32(Some(100)), Value::UInt32(Some(100)));
        assert_eq!(Value::UInt64(Some(1000)), Value::UInt64(Some(1000)));
        assert_eq!(
            Value::UInt128(Some(Box::new(10000))),
            Value::UInt128(Some(Box::new(10000)))
        );

        let mut m1 = HashMap::new();
        m1.insert(Value::Varchar(Some("a".into())), Value::Int32(Some(1)));
        let mut m2 = HashMap::new();
        m2.insert(Value::Varchar(Some("a".into())), Value::Int32(Some(1)));
        assert_eq!(
            Value::Map(
                Some(m1.into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
            Value::Map(
                Some(m2.into()),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int32(None)
                })
            ),
        );
    }

    #[test]
    fn value_hash() {
        let mut set = HashSet::new();
        set.insert(Value::Null);
        set.insert(Value::Boolean(Some(true)));
        set.insert(Value::Boolean(None));
        set.insert(Value::Int8(Some(1)));
        set.insert(Value::Int16(Some(2)));
        set.insert(Value::Int32(Some(3)));
        set.insert(Value::Int64(Some(4)));
        set.insert(Value::Int128(Some(Box::new(5))));
        set.insert(Value::UInt8(Some(6)));
        set.insert(Value::UInt16(Some(7)));
        set.insert(Value::UInt32(Some(8)));
        set.insert(Value::UInt64(Some(9)));
        set.insert(Value::UInt128(Some(Box::new(10))));
        set.insert(Value::Float32(Some(1.5)));
        set.insert(Value::Float32(None));
        set.insert(Value::Float64(Some(2.5)));
        set.insert(Value::Float64(None));
        set.insert(Value::Decimal(Some(Decimal::from(1)), 10, 2));
        set.insert(Value::Char(Some('a')));
        set.insert(Value::Varchar(Some("hello".into())));
        set.insert(Value::Blob(Some(vec![1, 2].into())));
        set.insert(Value::Uuid(Some(Uuid::nil())));
        set.insert(Value::Json(Some(serde_json::json!(1))));
        set.insert(Value::Array(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Int32(None),
                len: 1,
            }),
        ));
        set.insert(Value::List(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Int32(None),
                len: 0,
            }),
        ));
        set.insert(Value::Map(
            Some(HashMap::new().into()),
            Box::new(MapType {
                key: Value::Varchar(None),
                value: Value::Int32(None),
            }),
        ));
        let mut m_hash = HashMap::new();
        m_hash.insert(Value::Varchar(Some("k".into())), Value::Int32(Some(1)));
        set.insert(Value::Map(
            Some(m_hash.into()),
            Box::new(MapType {
                key: Value::Varchar(None),
                value: Value::Int32(None),
            }),
        ));
        set.insert(Value::Map(
            None,
            Box::new(MapType {
                key: Value::Varchar(None),
                value: Value::Int32(None),
            }),
        ));
        set.insert(Value::Struct(
            Some(vec![("a".into(), 1_i32.as_value())].into()),
            Box::new(StructType {
                fields: vec![("a".into(), i32::as_empty_value())],
                name: TableRef::new("t".into()),
            }),
        ));
        set.insert(Value::Struct(
            None,
            Box::new(StructType {
                fields: vec![("a".into(), i32::as_empty_value())],
                name: TableRef::new("t2".into()),
            }),
        ));
        set.insert(Value::Unknown(Some("x".into())));
        let d = time::Date::from_calendar_date(2024, time::Month::January, 15).unwrap();
        set.insert(Value::Date(Some(d)));
        let t = time::Time::from_hms(10, 30, 0).unwrap();
        set.insert(Value::Time(Some(t)));
        set.insert(Value::Timestamp(Some(time::PrimitiveDateTime::new(d, t))));
        set.insert(Value::TimestampWithTimezone(Some(
            time::PrimitiveDateTime::new(d, t).assume_utc(),
        )));
        set.insert(Value::Interval(Some(Interval::from_days(7))));
        assert!(set.len() >= 25);
    }

    #[test]
    fn null_equality_reflexive() {
        assert_eq!(Value::Null, Value::Null);
        assert_eq!(Value::Null, Value::Null.clone());
        let mut set = HashSet::new();
        set.insert(Value::Null);
        assert!(set.contains(&Value::Null), "HashSet lost Value::Null");
    }

    #[test]
    fn value_hash_consistency() {
        let mut f32_set = HashSet::new();
        f32_set.insert(Value::Float32(Some(0.0)));
        f32_set.insert(Value::Float32(Some(-0.0)));
        f32_set.insert(Value::Float32(Some(f32::from_bits(0x7fc0_0000))));
        f32_set.insert(Value::Float32(Some(f32::from_bits(0x7fc0_0001))));
        assert_eq!(f32_set.len(), 2);

        let mut f64_set = HashSet::new();
        f64_set.insert(Value::Float64(Some(0.0)));
        f64_set.insert(Value::Float64(Some(-0.0)));
        f64_set.insert(Value::Float64(Some(f64::from_bits(0x7ff8_0000_0000_0000))));
        f64_set.insert(Value::Float64(Some(f64::from_bits(0x7ff8_0000_0000_0001))));
        assert_eq!(f64_set.len(), 2);

        let a = Value::Array(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Decimal(None, 0, 2),
                len: 1,
            }),
        );
        let b = Value::Array(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Decimal(None, 10, 2),
                len: 1,
            }),
        );
        let c = Value::Array(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Decimal(None, 8, 2),
                len: 1,
            }),
        );
        assert_ne!(a, b);
        assert_ne!(a, c);
        assert_ne!(b, c);

        assert_eq!(a, a.clone());
        let mut set = HashSet::new();
        set.insert(a.clone());
        assert!(set.contains(&a));

        // Same for List and Map element types.
        let l1 = Value::List(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Decimal(None, 0, 2),
                len: 0,
            }),
        );
        let l2 = Value::List(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Decimal(None, 10, 2),
                len: 0,
            }),
        );
        assert_ne!(l1, l2);

        let m1 = Value::Map(
            Some(HashMap::new().into()),
            Box::new(MapType {
                key: Value::Decimal(None, 0, 2),
                value: Value::Int32(None),
            }),
        );
        let m2 = Value::Map(
            Some(HashMap::new().into()),
            Box::new(MapType {
                key: Value::Decimal(None, 10, 2),
                value: Value::Int32(None),
            }),
        );
        assert_ne!(m1, m2);

        let empty = Value::Map(
            Some(HashMap::new().into()),
            Box::new(MapType {
                key: Value::Varchar(None),
                value: Value::Int32(None),
            }),
        );
        let null = Value::Map(
            None,
            Box::new(MapType {
                key: Value::Varchar(None),
                value: Value::Int32(None),
            }),
        );

        let mut empty_hasher = DefaultHasher::new();
        empty.hash(&mut empty_hasher);

        let mut null_hasher = DefaultHasher::new();
        null.hash(&mut null_hasher);

        assert_ne!(empty, null);
        assert_ne!(empty_hasher.finish(), null_hasher.finish());
    }

    #[test]
    fn value_display() {
        assert_eq!(format!("{}", Value::Null), "NULL");
        assert_eq!(format!("{}", Value::Boolean(Some(true))), "true");
        assert_eq!(format!("{}", Value::Int32(Some(42))), "42");
        assert_eq!(format!("{}", Value::Float64(Some(3.14))), "3.14");
        assert_eq!(format!("{}", Value::Varchar(Some("hello".into()))), "hello");
        assert_eq!(format!("{}", Value::Char(Some('x'))), "x");
        assert_eq!(
            format!("{}", Value::Uuid(Some(Uuid::nil()))),
            "00000000-0000-0000-0000-000000000000"
        );
        assert_eq!(format!("{}", Value::UInt64(Some(999))), "999");
        assert_eq!(format!("{}", Value::Int128(Some(Box::new(-100)))), "-100");
        assert_eq!(format!("{}", Value::Boolean(Some(false))), "false");
    }

    #[test]
    fn value_value() {
        assert_eq!(
            Value::decode_value("hello".as_value()).expect("Could not get a value from a value"),
            Cow::Borrowed("hello").as_value()
        );
        assert_ne!("2hello".as_value(), Cow::Borrowed("1hello").as_value());
        assert_eq!(
            "hello".to_string().as_value(),
            Cow::Borrowed("hello").as_value(),
        );
        assert_ne!(
            Cow::Borrowed("hello3").as_value(),
            "hello4".to_string().as_value(),
        );
        assert!(matches!(Value::as_empty_value(), Value::Null));
        assert_eq!(
            <[u128; 23]>::as_empty_value(),
            Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::UInt128(None),
                    len: 23
                })
            )
        );
        assert!(Value::parse("some input").is_err());
    }

    #[test]
    fn collection_try_unsupported() {
        let arr = Value::Array(
            Some(vec![Value::Int32(Some(1))].into()),
            Box::new(CollectionType {
                element: Value::Int32(None),
                len: 1,
            }),
        );
        assert!(
            arr.clone()
                .try_as(&Value::Map(
                    None,
                    Box::new(MapType {
                        key: Value::Int32(None),
                        value: Value::Int32(None)
                    })
                ))
                .is_err()
        );
        assert!(
            arr.clone()
                .try_as(&Value::Array(
                    None,
                    Box::new(CollectionType {
                        element: Value::Int32(None),
                        len: 2
                    })
                ))
                .is_err()
        );
        let list = Value::List(
            Some(vec![Value::Int32(Some(1)), Value::Int32(Some(2))].into()),
            Box::new(CollectionType {
                element: Value::Int32(None),
                len: 0,
            }),
        );
        assert!(
            list.try_as(&Value::Array(
                None,
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 1
                })
            ))
            .is_err()
        );
    }

    #[test]
    fn collection_try_as() {
        // Array -> List with element coercion and null element preservation.
        let array = Value::Array(
            Some(vec![Value::UInt16(Some(7)), Value::UInt16(None)].into()),
            Box::new(CollectionType {
                element: Value::UInt16(None),
                len: 2,
            }),
        );
        let list_target = Value::List(
            None,
            Box::new(CollectionType {
                element: Value::Int32(None),
                len: 0,
            }),
        );
        assert_eq!(
            array.try_as(&list_target).unwrap(),
            Value::List(
                Some(vec![Value::Int32(Some(7)), Value::Int32(None)].into()),
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 0,
                }),
            )
        );

        // List -> Array when length matches.
        let list = Value::List(
            Some(vec![Value::Int16(Some(3)), Value::Int16(Some(4))].into()),
            Box::new(CollectionType {
                element: Value::Int16(None),
                len: 0,
            }),
        );
        let array_target = Value::Array(
            None,
            Box::new(CollectionType {
                element: Value::Int64(None),
                len: 2,
            }),
        );
        assert_eq!(
            list.try_as(&array_target).unwrap(),
            Value::Array(
                Some(vec![Value::Int64(Some(3)), Value::Int64(Some(4))].into()),
                Box::new(CollectionType {
                    element: Value::Int64(None),
                    len: 2,
                }),
            )
        );

        // Null array -> Null list.
        let null_array = Value::Array(
            None,
            Box::new(CollectionType {
                element: Value::UInt16(None),
                len: 3,
            }),
        );
        assert_eq!(null_array.try_as(&list_target).unwrap(), list_target);

        // JSON array -> List and Array.
        let json_arr = Value::Json(Some(serde_json::json!([1, null, 3])));
        assert_eq!(
            json_arr.clone().try_as(&list_target).unwrap(),
            Value::List(
                Some(
                    vec![
                        Value::Int32(Some(1)),
                        Value::Int32(None),
                        Value::Int32(Some(3))
                    ]
                    .into()
                ),
                Box::new(CollectionType {
                    element: Value::Int32(None),
                    len: 0,
                }),
            )
        );

        // Map key/value coercion and JSON object -> Map.
        let map_target = Value::Map(
            None,
            Box::new(MapType {
                key: Value::Varchar(None),
                value: Value::Int64(None),
            }),
        );
        let map = Value::Map(
            Some(Box::new(
                [(Value::Int32(Some(1)), Value::UInt16(Some(42)))]
                    .into_iter()
                    .collect(),
            )),
            Box::new(MapType {
                key: Value::Int32(None),
                value: Value::UInt16(None),
            }),
        );
        assert_eq!(
            map.try_as(&map_target).unwrap(),
            Value::Map(
                Some(Box::new(
                    [(Value::Varchar(Some("1".into())), Value::Int64(Some(42)))]
                        .into_iter()
                        .collect(),
                )),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int64(None),
                }),
            )
        );
        let json_obj = Value::Json(Some(serde_json::json!({"a": 10, "b": null})));
        assert_eq!(
            json_obj.try_as(&map_target).unwrap(),
            Value::Map(
                Some(Box::new(
                    [
                        (Value::Varchar(Some("a".into())), Value::Int64(Some(10))),
                        (Value::Varchar(Some("b".into())), Value::Int64(None)),
                    ]
                    .into_iter()
                    .collect(),
                )),
                Box::new(MapType {
                    key: Value::Varchar(None),
                    value: Value::Int64(None),
                }),
            )
        );
    }

    #[test]
    fn borrowed_values_outlive() {
        let values: [ValueOwned; 3] = {
            let text = String::from("borrowed text");
            let blob = vec![0u8, 255, 128];
            [
                Value::Varchar(Some(Cow::Borrowed(&text))),
                Value::Blob(Some(Cow::Borrowed(&blob))),
                Value::Unknown(Some(Cow::Borrowed(&text))),
            ]
            .map(Value::into_owned)
        };
        assert_eq!(
            values,
            [
                Value::Varchar(Some(Cow::Owned("borrowed text".into()))),
                Value::Blob(Some(Cow::Owned(vec![0, 255, 128]))),
                Value::Unknown(Some(Cow::Owned("borrowed text".into()))),
            ]
        );
    }

    #[test]
    fn owned_preserves_buffers() {
        for value in [
            Value::Varchar(Some(Cow::Owned("owned text".into()))),
            Value::Blob(Some(Cow::Owned(vec![0, 255, 128]))),
            Value::Unknown(Some(Cow::Owned("unknown text".into()))),
        ] {
            let pointer = match &value {
                Value::Varchar(Some(v)) | Value::Unknown(Some(v)) => v.as_ptr(),
                Value::Blob(Some(v)) => v.as_ptr(),
                _ => unreachable!(),
            };
            let owned = value.into_owned();
            let owned_pointer = match &owned {
                Value::Varchar(Some(Cow::Owned(v))) | Value::Unknown(Some(Cow::Owned(v))) => {
                    v.as_ptr()
                }
                Value::Blob(Some(Cow::Owned(v))) => v.as_ptr(),
                _ => panic!("Expected an owned payload"),
            };
            assert_eq!(owned_pointer, pointer);
        }
    }

    #[test]
    fn value_into_owned() {
        let date = time::Date::from_calendar_date(2024, Month::March, 2).unwrap();
        let time = time::Time::from_hms(9, 8, 7).unwrap();
        let ts = time::PrimitiveDateTime::new(date, time);
        for value in [
            Value::Boolean(Some(true)),
            Value::Int8(Some(-8)),
            Value::Int16(Some(-16)),
            Value::Int128(Some(Box::new(-128))),
            Value::UInt8(Some(8)),
            Value::UInt16(Some(16)),
            Value::UInt32(Some(32)),
            Value::UInt64(Some(64)),
            Value::UInt128(Some(Box::new(128))),
            Value::Float32(Some(1.5)),
            Value::Float64(Some(2.5)),
            Value::Char(Some('x')),
            Value::Varchar(Some(Cow::Borrowed("a"))),
            Value::Blob(Some(Cow::Borrowed(&[1, 2]))),
            Value::Date(Some(date)),
            Value::Time(Some(time)),
            Value::Timestamp(Some(ts)),
            Value::TimestampWithTimezone(Some(ts.assume_utc())),
            Value::Interval(Some(Interval::from_days(3))),
            Value::Uuid(Some(Uuid::nil())),
            Value::List(
                Some(vec![Value::Varchar(Some(Cow::Borrowed("b")))].into()),
                Box::new(CollectionType {
                    element: Value::Varchar(Some(Cow::Borrowed("b"))),
                    len: 0,
                }),
            ),
            Value::Map(
                Some(Box::new(HashMap::from([(
                    Value::Varchar(Some(Cow::Borrowed("k"))),
                    Value::Varchar(Some(Cow::Borrowed("v"))),
                )]))),
                Box::new(MapType {
                    key: Value::Varchar(Some(Cow::Borrowed("k"))),
                    value: Value::Varchar(Some(Cow::Borrowed("v"))),
                }),
            ),
            Value::Json(Some(serde_json::json!({"a": 1}))),
            Value::Struct(
                Some(vec![("f".into(), Value::Varchar(Some(Cow::Borrowed("c"))))].into()),
                Box::new(StructType {
                    fields: vec![("f".into(), Value::Varchar(Some(Cow::Borrowed("c"))))],
                    name: TableRef::new(Cow::Borrowed("s")),
                }),
            ),
            Value::Unknown(Some(Cow::Borrowed("u"))),
        ] {
            assert_eq!(value.clone().into_owned(), value);
        }
    }
}
