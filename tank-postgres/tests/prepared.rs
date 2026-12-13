#![allow(dead_code)]
use futures::stream::TryStreamExt;
use serde_json::json;
use std::collections::HashMap;
use tank::{AsValue, ConnectionPool, Driver, Executor, Row, Value};

pub(crate) async fn prepared<D: Driver>(pool: &mut impl ConnectionPool<D>) {
    let mut connection = pool
        .get()
        .await
        .expect("Could not get a connection from the pool");

    // JSON, JSONB, NULL JSON, and Map parameter binding.
    {
        let mut prepared = connection
            .prepare("SELECT $1::json, $2::jsonb, $3::json, $4::jsonb")
            .await
            .expect("Failed to prepare JSON parameter query");
        let doc = json!({"hello": "world", "n": 42});
        let map = HashMap::from([("k".to_string(), 7_i32)]);
        prepared.bind(&doc).unwrap();
        prepared.bind(&doc).unwrap();
        prepared.bind(Option::<serde_json::Value>::None).unwrap();
        prepared.bind(map).unwrap();
        let rows: Vec<_> = connection
            .fetch(&mut prepared)
            .and_then(|row| async move {
                Ok((
                    serde_json::Value::decode_value(row.value(0))?,
                    serde_json::Value::decode_value(row.value(1))?,
                    Option::<serde_json::Value>::decode_value(row.value(2))?,
                    serde_json::Value::decode_value(row.value(3))?,
                ))
            })
            .try_collect()
            .await
            .expect("JSON parameter binding failed");
        assert_eq!(rows, vec![(doc.clone(), doc, None, json!({"k": 7}))]);
    }

    // Valid i128/u128 values within Decimal range must bind to NUMERIC.
    for value in [
        Value::Int128(Some(Box::new(-42))),
        Value::UInt128(Some(Box::new(42))),
    ] {
        let mut prepared = connection.prepare("SELECT $1::NUMERIC").await.unwrap();
        prepared.bind(value.clone()).unwrap();
        let rows: Vec<_> = connection
            .fetch(&mut prepared)
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("Binding {value:?} failed: {e:#}"));
        assert!(!rows[0].value(0).unwrap().is_null());
    }

    // Out-of-range i128/u128 inside arrays must error instead of silently binding SQL NULL.
    for values in [vec![i128::MAX].as_value(), vec![u128::MAX].as_value()] {
        let mut prepared = connection.prepare("SELECT $1::NUMERIC[]").await.unwrap();
        prepared.bind(values.clone()).unwrap();
        let result: Result<Vec<_>, _> = connection.fetch(&mut prepared).try_collect().await;
        assert!(
            result.is_err(),
            "Out-of-range {values:?} must fail instead of binding [NULL]"
        );
    }
}
