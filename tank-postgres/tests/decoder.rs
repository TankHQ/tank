#![allow(dead_code)]
use futures::stream::StreamExt;
use std::{borrow::Cow, pin::pin};
use tank::{ConnectionPool, Driver, Executor, Row, Value};

/// Scalar decoders (int4, int8, text, bytea) must round-trip representative inputs
/// and borrowed text must survive subsequent buffer reuse once owned.
pub(crate) async fn decoder<D: Driver>(pool: &mut impl ConnectionPool<D>) {
    let mut connection = pool
        .get()
        .await
        .expect("Could not get a connection from the pool");

    for number in [i32::MIN, -1, 0, 1, i32::MAX] {
        let mut rows = pin!(connection.fetch(format!("SELECT '{number}'::int4")));
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.value(0).unwrap().as_ref(), &Value::Int32(Some(number)));
    }

    for text in ["", "abc", "too long", "Non-ASCII: \u{e9} \u{1f680}"] {
        let mut rows = pin!(connection.fetch(format!("SELECT '{text}'::text")));
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(
            row.value(0).unwrap().as_ref(),
            &Value::Varchar(Some(text.into()))
        );
    }

    for bytes in ["\\x", "\\x0011ff", "\\xff"] {
        let mut rows = pin!(connection.fetch(format!("SELECT '{bytes}'::bytea")));
        let row = rows.next().await.unwrap().unwrap();
        let Value::Blob(Some(raw)) = row.value(0).unwrap().into_owned() else {
            panic!("Expected a blob");
        };
        let expected: Vec<u8> = bytes
            .trim_start_matches("\\x")
            .as_bytes()
            .chunks(2)
            .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            .collect();
        assert_eq!(&raw[..], &expected[..]);
    }

    for number in [i64::MIN, -1, 0, 1, i64::MAX] {
        let mut rows = pin!(connection.fetch(format!("SELECT '{number}'::int8")));
        let row = rows.next().await.unwrap().unwrap();
        assert_eq!(row.value(0).unwrap().as_ref(), &Value::Int64(Some(number)));
    }

    // A NULL for each scalar decodes to a null value.
    {
        let mut rows =
            pin!(connection.fetch("SELECT NULL::int4, NULL::text, NULL::bytea, NULL::int8"));
        let row = rows.next().await.unwrap().unwrap();
        for index in 0..4 {
            assert!(row.value(index).unwrap().is_null());
        }
    }

    // Textual scalar types borrow from the driver buffer, so a retained row must
    // own a copy that survives further queries.
    let owned = {
        let mut rows = pin!(connection.fetch("SELECT 'borrowed'::text"));
        let row = rows.next().await.unwrap().unwrap();
        row.into_owned()
    };
    connection
        .execute("SELECT 'overwrite the read buffer'")
        .await
        .unwrap();
    assert_eq!(
        owned.value(0).unwrap().as_ref(),
        &Value::Varchar(Some(Cow::Borrowed("borrowed")))
    );
}
