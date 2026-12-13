#![allow(dead_code)]
use futures::stream::TryStreamExt;
use indoc::indoc;
use tank::{
    AsValue, Connection, ConnectionPool, Driver, Executor, Row, Sql, Transaction, Value, expr,
};

pub(crate) async fn structure<D: Driver>(pool: &mut impl ConnectionPool<D>) {
    let mut connection = pool
        .get()
        .await
        .expect("Could not get a connection from the pool");
    let connection = connection.as_mut();
    let driver = connection.driver();

    // users
    let mut tx = connection
        .begin()
        .await
        .expect("Failed to start a transaction");
    tx.execute(indoc! {r#"
        DROP TABLE IF EXISTS users;
        CREATE TABLE users (
            id INTEGER,
            info STRUCT (name VARCHAR, age INTEGER, email VARCHAR)
        );
        INSERT INTO users VALUES
            (1, {name: 'Alice', age: 30, email: 'alice@example.com'}),
            (2, {name: 'Bob', age: 25, email: 'bob@example.com'}),
            (3, {name: 'Charlie', age: 35, email: 'charlie@example.com'});
    "#})
        .await
        .expect("Failed to initialize users");
    tx.commit().await.expect("Failed to commit the transaction");

    {
        let users = connection
            .fetch(
                Sql()
                    .select(expr!(id, info, info.name as name))
                    .from("users")
                    .where_expr(expr!(info.age >= 30))
                    .order_by(expr!(id ASC))
                    .build(&driver),
            )
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to query");
        assert_eq!(users.len(), 2);
        assert_eq!(
            String::decode_value(users[0].get_column("name").unwrap()).unwrap(),
            "Alice"
        );
        assert_eq!(
            String::decode_value(users[1].get_column("name").unwrap()).unwrap(),
            "Charlie"
        );
        let Value::Struct(Some(alice), t) = users[0].get_column("info").unwrap().into_owned()
        else {
            panic!("Expected the field to be a struct containing some value");
        };
        assert_eq!(t.name.name, "");
        assert_eq!(
            t.fields,
            [
                ("name".to_string(), Value::Varchar(None)),
                ("age".to_string(), Value::Int32(None)),
                ("email".to_string(), Value::Varchar(None)),
            ]
        );
        assert_eq!(
            alice.as_ref(),
            [
                ("name".into(), Value::Varchar(Some("Alice".into()))),
                ("age".into(), Value::Int32(Some(30))),
                (
                    "email".into(),
                    Value::Varchar(Some("alice@example.com".into()))
                ),
            ]
        );
        let Value::Struct(Some(charlie), ..) = users[1].get_column("info").unwrap().into_owned()
        else {
            panic!("Expected struct for Charlie");
        };
        assert_eq!(charlie[0].1, Value::Varchar(Some("Charlie".into())));
        assert_eq!(charlie[1].1, Value::Int32(Some(35)));
    }

    // complex_items
    connection
        .execute(indoc! {r#"
            CREATE TABLE complex_items (
                id INTEGER,
                data STRUCT(tags VARCHAR[], meta STRUCT(priority INTEGER, label VARCHAR))
            );
            INSERT INTO complex_items VALUES
                (100, {tags: ['urgent', 'work'], meta: {priority: 1, label: 'high'}});
        "#})
        .await
        .expect("Failed to create complex table");

    {
        let items = connection
            .fetch(
                Sql()
                    .select(expr!(
                        data,
                        data.tags[0] as first_tag,
                        data.meta.label as label
                    ))
                    .from("complex_items")
                    .where_expr(expr!(id == 100 && data.meta.priority == 1))
                    .build(&driver),
            )
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to query complex items");
        assert_eq!(items.len(), 1);
        assert_eq!(
            String::decode_value(items[0].get_column("first_tag").unwrap()).unwrap(),
            "urgent"
        );
        assert_eq!(
            String::decode_value(items[0].get_column("label").unwrap()).unwrap(),
            "high"
        );
        let Value::Struct(Some(data), t) = items[0].get_column("data").unwrap().into_owned() else {
            panic!("Expected complex struct");
        };
        assert_eq!(t.fields[0].0, "tags");
        match &data[0].1 {
            Value::List(Some(list), _) => assert_eq!(
                list.as_ref(),
                [
                    Value::Varchar(Some("urgent".into())),
                    Value::Varchar(Some("work".into())),
                ]
            ),
            other => panic!("Expected List for tags, got {other:?}"),
        }
        assert_eq!(t.fields[1].0, "meta");
        let Value::Struct(Some(meta), _) = &data[1].1 else {
            panic!("Expected nested struct for meta, got {:?}", data[1].1);
        };
        assert_eq!(
            meta.as_ref(),
            [
                ("priority".into(), Value::Int32(Some(1))),
                ("label".into(), Value::Varchar(Some("high".into()))),
            ]
        );
    }

    // null_checks
    connection
        .execute(indoc! {r#"
            CREATE TABLE null_checks (
                id INTEGER,
                info STRUCT(name VARCHAR, score INTEGER)
            );
            INSERT INTO null_checks VALUES
                (1, NULL),
                (2, {'name': NULL, 'score': 3});
        "#})
        .await
        .expect("Failed to create null_checks table");

    {
        let null_rows = connection
            .fetch(
                Sql()
                    .select(expr!(id, info))
                    .from("null_checks")
                    .order_by(expr!(id ASC))
                    .build(&driver),
            )
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to query null_checks");
        assert_eq!(null_rows.len(), 2);

        let Value::Struct(None, t) = null_rows[0].get_column("info").unwrap().into_owned() else {
            panic!("Expected NULL struct for row 1");
        };
        assert_eq!(t.fields.len(), 2);
        assert_eq!(t.fields[0].0, "name");
        assert_eq!(t.fields[1].0, "score");

        let Value::Struct(Some(values), ..) = null_rows[1].get_column("info").unwrap().into_owned()
        else {
            panic!("Expected valid struct for row 2");
        };
        assert_eq!(
            values.as_ref(),
            [
                ("name".into(), Value::Varchar(None)),
                ("score".into(), Value::Int32(Some(3))),
            ]
        );
    }

    // timestamp_resolution: TIMESTAMP_S, TIMESTAMP_MS, TIMESTAMP_NS
    connection
        .execute(indoc! {r#"
            CREATE TABLE ts_resolution (
                id INTEGER,
                ts_s TIMESTAMP_S,
                ts_ms TIMESTAMP_MS,
                ts_ns TIMESTAMP_NS
            );
            INSERT INTO ts_resolution VALUES
                (1, '2025-06-15 12:30:45', '2025-06-15 12:30:45.123', '2025-06-15 12:30:45.123456789');
        "#})
        .await
        .expect("Failed to create ts_resolution table");

    {
        let ts_rows = connection
            .fetch(
                Sql()
                    .select(expr!(ts_s, ts_ms, ts_ns))
                    .from("ts_resolution")
                    .where_expr(expr!(id == 1))
                    .build(&driver),
            )
            .try_collect::<Vec<_>>()
            .await
            .expect("Failed to query ts_resolution");
        assert_eq!(ts_rows.len(), 1);
        let expected_date = time::Date::from_calendar_date(2025, time::Month::June, 15).unwrap();
        for col in ["ts_s", "ts_ms", "ts_ns"] {
            let Value::Timestamp(Some(ts)) = ts_rows[0].get_column(col).unwrap().into_owned()
            else {
                panic!("Expected Timestamp for {col}");
            };
            assert_eq!(ts.date(), expected_date);
            assert_eq!((ts.hour(), ts.minute(), ts.second()), (12, 30, 45));
        }
    }
}
