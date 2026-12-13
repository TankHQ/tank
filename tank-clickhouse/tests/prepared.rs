mod init;

use crate::init::init_clickhouse;
use std::collections::HashMap;
use tank::{
    AnyQuery, AsValue, ConnectionPool, Context, Driver, Executor, Expression, Fragment, PoolConfig,
    Prepared, RawQuery, Row, Value, expr, stream::TryStreamExt,
};
use tank_clickhouse::{ClickHouseDriver, ClickHousePrepared, ClickHouseSqlWriter};

fn render(expression: &dyn Expression) -> RawQuery {
    let writer = ClickHouseSqlWriter::new();
    let mut out = AnyQuery::default();
    let mut context = Context::fragment(Fragment::SqlSelect);
    expression.write_query(&writer, &mut context, &mut out);
    let AnyQuery::Raw(raw) = out else {
        panic!("The writer only produces raw queries");
    };
    raw
}

#[test]
fn build_parameterized_sql() {
    let writer = ClickHouseSqlWriter::new();
    let RawQuery(sql) = render(&expr!(a == ? && b == ?));
    let mut prepared = ClickHousePrepared::new(sql);
    prepared.bind(1_i64).unwrap();
    prepared.bind("x").unwrap();
    let (directive, built) = writer.build_parameterized_sql(&prepared).unwrap();
    let directive = directive.expect("Bound values must produce a SET directive");
    assert!(directive.starts_with("SET param_p0 = "), "{directive}");
    assert!(directive.contains("param_p1 = "), "{directive}");
    assert!(built.contains("{p0:Nullable(Int64)}"), "{built}");
    assert!(built.contains("{p1:Nullable(String)}"), "{built}");
}

#[test]
fn build_unmarked_sql() {
    let writer = ClickHouseSqlWriter::new();
    let prepared = ClickHousePrepared::new("SELECT 1".to_string());
    let (directive, built) = writer.build_parameterized_sql(&prepared).unwrap();
    assert!(directive.is_none());
    assert_eq!(built, "SELECT 1");
}

#[test]
fn bind_past_end() {
    let mut prepared = ClickHousePrepared::new("SELECT 1".to_string());
    assert!(prepared.bind(1_i64).is_err());
}

#[test]
fn bind_null_value() {
    let writer = ClickHouseSqlWriter::new();
    let RawQuery(sql) = render(&expr!(a == ?));
    let mut prepared = ClickHousePrepared::new(sql);
    prepared.bind(Option::<i64>::None).unwrap();
    let (directive, built) = writer.build_parameterized_sql(&prepared).unwrap();
    let directive = directive.expect("A NULL binding still produces a SET directive");
    assert!(directive.contains("'\\\\N'"), "{directive}");
    assert!(built.contains("Nullable(Nothing)"), "{built}");
}

#[test]
fn bind_index_reuse() {
    let writer = ClickHouseSqlWriter::new();
    let RawQuery(sql) = render(&expr!(a == ? && b == ?));
    let mut prepared = ClickHousePrepared::new(sql);
    prepared.bind_index(10_i32, 1).unwrap();
    prepared.bind_index(20_i32, 0).unwrap();
    let (_, built) = writer.build_parameterized_sql(&prepared).unwrap();
    assert!(built.contains("Nullable(Int32)}"), "{built}");

    let taken = prepared.take_params();
    assert_eq!(taken.len(), 2);
    assert_eq!(taken[0], Value::Int32(Some(20)));
    let (directive, built) = writer.build_parameterized_sql(&prepared).unwrap();
    assert!(directive.is_none());
    assert!(built.contains("Nullable(Nothing)"), "{built}");

    prepared.bind(1_i64).unwrap();
    prepared.clear_bindings().unwrap();
    let (directive, _) = writer.build_parameterized_sql(&prepared).unwrap();
    assert!(directive.is_none());
}

#[test]
fn scanned_markers_ordered() {
    let RawQuery(sql) = render(&expr!(a == ? && b == ?));
    let prepared = ClickHousePrepared::new(sql);
    let markers = prepared.markers();
    assert_eq!(markers.len(), 2);
    assert!(markers[0].begin < markers[0].end);
    assert!(markers[0].end <= markers[1].begin);
    assert!(markers[1].end <= prepared.sql().len());
}

#[test]
fn marker_scan_literals() {
    let writer = ClickHouseSqlWriter::new();

    let RawQuery(sql) = render(&expr!(tag == "{prefix}" && a == ? && b == ?));
    let mut prepared = ClickHousePrepared::new(sql);
    assert_eq!(prepared.markers().len(), 2);
    prepared.bind(42_i32).unwrap();
    prepared.bind("ok").unwrap();
    let (_, built) = writer.build_parameterized_sql(&prepared).unwrap();
    assert!(built.contains("'{prefix}'"), "{built}");
    assert!(built.contains("{p0:Nullable(Int32)}"), "{built}");
    assert!(built.contains("{p1:Nullable(String)}"), "{built}");

    let RawQuery(sql) = render(&expr!(note != "{p0:Nullable(String)}" && a == ?));
    let mut prepared = ClickHousePrepared::new(sql);
    assert_eq!(prepared.markers().len(), 1);
    prepared.bind(42_i32).unwrap();
    let (_, built) = writer.build_parameterized_sql(&prepared).unwrap();
    assert!(built.contains("'{p0:Nullable(String)}'"), "{built}");
    assert!(built.contains("{p0:Nullable(Int32)}"), "{built}");
}

#[test]
fn bind_composite_types() {
    let writer = ClickHouseSqlWriter::new();
    let RawQuery(sql) = render(&expr!(a == ? && b == ?));
    let mut prepared = ClickHousePrepared::new(sql);
    prepared.bind(vec![1_i32, 2]).unwrap();
    prepared
        .bind(HashMap::from([("k".to_string(), 3_i32)]))
        .unwrap();
    let (_, built) = writer.build_parameterized_sql(&prepared).unwrap();
    assert!(built.contains("{p0:Array(Int32)}"), "{built}");
    assert!(built.contains("{p1:Map(String,Int32)}"), "{built}");
}

#[tokio::test]
async fn bind_composite_live() {
    let (url, container) = init_clickhouse().await;
    let container = container.expect("Could not launch the ClickHouse container");
    let driver = ClickHouseDriver::new();
    let pool = driver
        .connect_pool(url, PoolConfig::new())
        .await
        .expect("Failed to connect");
    let mut conn = pool.get().await.expect("Failed to get connection");
    let mut prepared = conn
        .prepare("SELECT {p0:Nullable(String)}, {p1:Nullable(String)}")
        .await
        .expect("Failed to prepare composite param query");
    prepared.bind(vec![1_i32, 2]).unwrap();
    prepared
        .bind(vec!["a".to_string(), "b".to_string()])
        .unwrap();
    let rows: Vec<_> = conn
        .fetch(&mut prepared)
        .and_then(|row| async move {
            Ok((
                Vec::<i32>::decode_value(row.value(0))?,
                Vec::<String>::decode_value(row.value(1))?,
            ))
        })
        .try_collect()
        .await
        .expect("Composite parameter binding failed on ClickHouse");
    assert_eq!(
        rows,
        vec![(vec![1, 2], vec!["a".to_string(), "b".to_string()])]
    );
    drop(container);
}
