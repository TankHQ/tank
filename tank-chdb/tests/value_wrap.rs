use futures::stream::{StreamExt, TryStreamExt};
use std::{pin::pin, sync::Mutex};
use tank::{AsValue, Connection, Executor, QueryResult, Row, Value};
use tank_chdb::{ChDBConnection, ChDBDriver};

static MUTEX: Mutex<()> = Mutex::new(());

#[tokio::test]
async fn empty_select() {
    let _guard = MUTEX.lock().unwrap();
    let mut connection = ChDBConnection::connect(&ChDBDriver::new(), "chdb://".into())
        .await
        .unwrap();
    let mut results = pin!(connection.run("SELECT number AS n FROM numbers(0)"));
    assert!(results.next().await.is_none());
}

#[tokio::test]
async fn no_output_affected() {
    let _guard = MUTEX.lock().unwrap();
    let mut connection = ChDBConnection::connect(&ChDBDriver::new(), "chdb://".into())
        .await
        .unwrap();
    {
        let mut results = pin!(connection.run("CREATE TABLE no_output (n UInt8) ENGINE=Memory"));
        let Some(Ok(QueryResult::Affected(affected))) = results.next().await else {
            panic!("No output must return effects");
        };
        assert_eq!(affected.rows_affected, None);
        assert!(results.next().await.is_none());
    }
    connection.execute("DROP TABLE no_output").await.unwrap();
}

#[tokio::test]
async fn metadata_column_order() {
    let _guard = MUTEX.lock().unwrap();
    let mut connection = ChDBConnection::connect(&ChDBDriver::new(), "chdb://".into())
        .await
        .unwrap();
    let mut rows =
        pin!(connection.fetch(
            "SELECT 'hello' AS `t.z`, toUInt8(7) AS a, CAST(NULL AS Nullable(String)) AS nil"
        ));
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.labels(), ["z", "a", "nil"]);
    assert_eq!(
        row.value(0).unwrap().as_ref(),
        &Value::Varchar(Some("hello".into()))
    );
    assert_eq!(row.value(1).unwrap().into_owned(), Value::UInt8(Some(7)));
    assert_eq!(row.value(2).unwrap().as_ref(), &Value::Null);
}

#[tokio::test]
async fn malformed_query_error() {
    let _guard = MUTEX.lock().unwrap();
    let mut connection = ChDBConnection::connect(&ChDBDriver::new(), "chdb://".into())
        .await
        .unwrap();
    assert!(connection.execute("SELECT (").await.is_err());
    assert!(
        connection
            .execute("SELECT * FROM no_such_value_wrap_table")
            .await
            .is_err()
    );
    assert_eq!(
        connection
            .fetch("SELECT 1")
            .try_collect::<Vec<_>>()
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn duplicate_column_labels() {
    let _guard = MUTEX.lock().unwrap();
    let mut connection = ChDBConnection::connect(&ChDBDriver::new(), "chdb://".into())
        .await
        .unwrap();
    let mut rows = pin!(connection.fetch("SELECT * FROM (SELECT 1 AS n) a, (SELECT 2 AS n) b"));
    let row = rows.next().await.unwrap().unwrap();
    assert_eq!(row.labels(), ["n", "n"]);
    assert_eq!(row.value(0).unwrap().into_owned(), Value::UInt8(Some(1)));
    assert_eq!(row.value(1).unwrap().into_owned(), Value::UInt8(Some(2)));
}

#[tokio::test]
async fn native_complex_types() {
    let _guard = MUTEX.lock().unwrap();
    let mut connection = ChDBConnection::connect(&ChDBDriver::new(), "chdb://".into())
        .await
        .unwrap();
    let rows = connection
        .fetch(
            "SELECT \
                toLowCardinality('alpha') AS lc, \
                CAST(NULL AS LowCardinality(Nullable(String))) AS lc_null, \
                toFixedString('hi', 4) AS fs, \
                [toInt32(10), toInt32(20)] AS arr, \
                map('k', toInt32(7)) AS mp \
             FROM numbers(5) SETTINGS max_block_size=2, max_threads=1",
        )
        .try_collect::<Vec<_>>()
        .await
        .unwrap();
    // Verifies retained rows across multiple chunks stay intact.
    assert_eq!(rows.len(), 5);
    for row in &rows {
        assert_eq!(
            row.value(0).unwrap().as_ref(),
            &Value::Varchar(Some("alpha".into()))
        );
        assert_eq!(row.value(1).unwrap().as_ref(), &Value::Null);
        assert_eq!(
            row.value(2).unwrap().as_ref(),
            &Value::Varchar(Some("hi".into()))
        );
        assert!(matches!(row.value(3).unwrap().as_ref(), Value::List(Some(v), _) if v.len() == 2));
        assert!(matches!(row.value(4).unwrap().as_ref(), Value::Map(Some(m), _) if m.len() == 1));
    }
}

#[tokio::test]
async fn bind_composite_params() {
    let _guard = MUTEX.lock().unwrap();
    let mut connection = ChDBConnection::connect(&ChDBDriver::new(), "chdb://".into())
        .await
        .unwrap();
    let mut prepared = connection
        .prepare("SELECT {p0:Nullable(String)}, {p1:Nullable(String)}")
        .await
        .expect("Failed to prepare composite param query");
    prepared.bind(vec![1_i32, 2]).unwrap();
    prepared
        .bind(vec!["a".to_string(), "b".to_string()])
        .unwrap();
    let rows: Vec<_> = connection
        .fetch(&mut prepared)
        .and_then(|row| async move {
            Ok((
                Vec::<i32>::decode_value(row.value(0))?,
                Vec::<String>::decode_value(row.value(1))?,
            ))
        })
        .try_collect()
        .await
        .expect("Composite parameter binding failed on chDB");
    assert_eq!(
        rows,
        vec![(vec![1, 2], vec!["a".to_string(), "b".to_string()])]
    );
}
