#![allow(dead_code)]
use futures::stream::{StreamExt, TryStreamExt};
use serde_json::json;
use std::{borrow::Cow, collections::HashMap, pin::pin};
use tank::{AsQuery, AsValue, ConnectionPool, Driver, Executor, Row, RowOwned, Value};

async fn fetch_one<D: Driver>(
    connection: &mut impl Executor<Driver = D>,
    query: impl AsQuery<D> + Send,
) -> RowOwned {
    let mut rows = pin!(connection.fetch(query));
    rows.next().await.unwrap().unwrap().into_owned()
}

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
            .map_ok(Row::into_owned)
            .try_collect()
            .await
            .unwrap_or_else(|e| panic!("Binding {value:?} failed: {e:#}"));
        assert!(!rows[0].value(0).unwrap().is_null());
    }

    // Out-of-range i128/u128 inside arrays must error instead of silently binding SQL NULL.
    for values in [vec![i128::MAX].as_value(), vec![u128::MAX].as_value()] {
        let mut prepared = connection.prepare("SELECT $1::NUMERIC[]").await.unwrap();
        prepared.bind(values.clone()).unwrap();
        let result: Result<Vec<_>, _> = connection
            .fetch(&mut prepared)
            .map_ok(Row::into_owned)
            .try_collect()
            .await;
        assert!(
            result.is_err(),
            "Out-of-range {values:?} must fail instead of binding [NULL]"
        );
    }

    // Reuse parameter storage and reset bindings across varying lengths and NULLs.
    {
        let mut query = connection.prepare("SELECT $1::text").await.unwrap();
        for (value, expected) in [
            ("a reasonably long string", "a reasonably long string"),
            ("shorter", "shorter"),
            ("", ""),
        ] {
            query.bind(value).unwrap();
            let row = fetch_one(&mut connection, &mut query).await;
            assert_eq!(
                row.value(0).unwrap().as_ref(),
                &Value::Varchar(Some(expected.into()))
            );
        }
        query.bind(None::<String>).unwrap();
        let row = fetch_one(&mut connection, &mut query).await;
        assert!(row.value(0).unwrap().is_null());

        query.bind("after null").unwrap();
        let row = fetch_one(&mut connection, &mut query).await;
        assert_eq!(
            row.value(0).unwrap().as_ref(),
            &Value::Varchar(Some("after null".into()))
        );
    }

    // Indexed binding replaces without shifting other parameters.
    {
        let mut query = connection.prepare("SELECT $1::int, $2::int").await.unwrap();
        query.bind(1_i32).unwrap().bind(2_i32).unwrap();
        query.bind_index(3_i32, 0).unwrap();
        let row = fetch_one(&mut connection, &mut query).await;
        assert_eq!(row.value(0).unwrap().as_ref(), &Value::Int32(Some(3)));
        assert_eq!(row.value(1).unwrap().as_ref(), &Value::Int32(Some(2)));
    }

    // Borrowed bindings are owned by the prepared statement.
    {
        let mut query = connection
            .prepare("SELECT $1::text, $2::bytea")
            .await
            .unwrap();
        {
            let text = String::from("borrowed text");
            let bytes = vec![0_u8, 17, 255];
            query.bind(text.as_str()).unwrap();
            query
                .bind(Value::Blob(Some(Cow::Borrowed(&bytes))))
                .unwrap();
        }
        let row = fetch_one(&mut connection, &mut query).await;
        assert_eq!(
            row.value(0).unwrap().as_ref(),
            &Value::Varchar(Some("borrowed text".into()))
        );
        assert_eq!(
            row.value(1).unwrap().as_ref(),
            &Value::Blob(Some(Cow::Borrowed(&[0, 17, 255])))
        );
    }

    // Clears bindings after a partial encoding failure and on explicit clear_bindings.
    {
        let mut query = connection.prepare("SELECT $1::int, $2::int").await.unwrap();
        query.bind(1_i32).unwrap().bind(2_i32).unwrap();
        let row = fetch_one(&mut connection, &mut query).await;
        assert_eq!(row.value(0).unwrap().as_ref(), &Value::Int32(Some(1)));
        assert_eq!(row.value(1).unwrap().as_ref(), &Value::Int32(Some(2)));

        query.bind(3_i32).unwrap();
        query
            .bind(Value::Unknown(Some("unsupported".into())))
            .unwrap();
        assert!(
            connection
                .fetch(&mut query)
                .map_ok(Row::into_owned)
                .try_collect::<Vec<_>>()
                .await
                .is_err()
        );

        query.bind(4_i32).unwrap().bind(5_i32).unwrap();
        let row = fetch_one(&mut connection, &mut query).await;
        assert_eq!(row.value(0).unwrap().as_ref(), &Value::Int32(Some(4)));
        assert_eq!(row.value(1).unwrap().as_ref(), &Value::Int32(Some(5)));

        query.bind(6_i32).unwrap();
        query.clear_bindings().unwrap();
        query.bind(7_i32).unwrap().bind(8_i32).unwrap();
        let row = fetch_one(&mut connection, &mut query).await;
        assert_eq!(row.value(0).unwrap().as_ref(), &Value::Int32(Some(7)));
        assert_eq!(row.value(1).unwrap().as_ref(), &Value::Int32(Some(8)));
    }
}
