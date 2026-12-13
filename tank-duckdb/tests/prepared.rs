use futures::stream::TryStreamExt;
use rust_decimal::Decimal;
use serde_json::Value as JsonValue;
use tank::{Connection, Executor, Prepared, Query, Row, Value};
use tank_duckdb::{DuckDBConnection, DuckDBDriver};
use tank_tests::init_logs;

#[tokio::test]
async fn bind_decimal_list() {
    init_logs();
    let mut connection =
        DuckDBConnection::connect(&DuckDBDriver::new(), "duckdb://:memory:?threads=1".into())
            .await
            .unwrap();
    let expected = vec![Decimal::new(125, 2), Decimal::new(-375, 2)];
    let Query::Prepared(mut prepared) = connection.prepare("SELECT ?").await.unwrap() else {
        panic!("Expected a prepared statement");
    };
    prepared.bind(expected.clone()).unwrap();
    let rows: Vec<_> = connection
        .fetch(Query::<DuckDBDriver>::Prepared(prepared))
        .try_collect()
        .await
        .unwrap();
    let decoded = match rows[0].value(0).map(|v| v.into_owned()) {
        Some(Value::List(Some(values), ..)) => values
            .into_iter()
            .map(|v| match v {
                Value::Decimal(Some(d), ..) => d.normalize(),
                other => panic!("Expected decimal element, got {other:?}"),
            })
            .collect::<Vec<_>>(),
        other => panic!("Expected decimal list, got {other:?}"),
    };
    assert_eq!(
        decoded,
        expected
            .into_iter()
            .map(|d| d.normalize())
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn bind_json_null() {
    init_logs();
    let mut connection =
        DuckDBConnection::connect(&DuckDBDriver::new(), "duckdb://:memory:?threads=1".into())
            .await
            .unwrap();
    let Query::Prepared(mut prepared) = connection.prepare("SELECT ?").await.unwrap() else {
        panic!("Expected a prepared statement");
    };
    prepared.bind(vec![JsonValue::Null]).unwrap();
    let rows: Vec<_> = connection
        .fetch(Query::<DuckDBDriver>::Prepared(prepared))
        .try_collect()
        .await
        .unwrap();
    match rows[0].value(0).map(|v| v.into_owned()) {
        Some(Value::List(Some(values), ..)) => {
            assert_eq!(values.len(), 1);
            assert!(
                values[0].is_null(),
                "Expected SQL NULL inside list, got {:?}",
                values[0]
            );
        }
        other => panic!("Expected list, got {other:?}"),
    }
}
