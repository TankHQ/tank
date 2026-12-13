#![allow(dead_code)]
use serde_json::{Value as JsonValue, json};
use tank::{ConnectionPool, Driver, Entity, Executor, expr};
use time::{Date, Month, OffsetDateTime, Time, UtcOffset};

#[derive(Entity, Debug, PartialEq)]
#[tank(name = "prepared_typed_items")]
struct PreparedTypedItem {
    #[tank(primary_key)]
    id: i32,
    recorded_at: OffsetDateTime,
    payload: JsonValue,
}

pub(crate) async fn prepared<D: Driver>(pool: &mut impl ConnectionPool<D>) {
    let mut connection = pool
        .get()
        .await
        .expect("Could not get a connection from the pool");

    PreparedTypedItem::drop_table(&mut connection, true, false)
        .await
        .unwrap();
    PreparedTypedItem::create_table(&mut connection, true, true)
        .await
        .unwrap();

    let recorded_at = OffsetDateTime::new_in_offset(
        Date::from_calendar_date(2025, Month::June, 15).unwrap(),
        Time::from_hms_milli(12, 30, 45, 123).unwrap(),
        UtcOffset::from_hms(2, 0, 0).unwrap(),
    );
    let payload = json!({"status": "ok", "count": 3});

    let mut prepared = connection
        .prepare(r#"INSERT INTO "prepared_typed_items" ("id", "recorded_at", "payload") VALUES (?, ?, ?)"#)
        .await
        .unwrap();
    prepared.bind(1_i32).unwrap();
    prepared.bind(recorded_at).unwrap();
    prepared.bind(payload.clone()).unwrap();
    connection.execute(&mut prepared).await.unwrap();

    let loaded = PreparedTypedItem::find_one(&mut connection, expr!(PreparedTypedItem::id == 1))
        .await
        .unwrap()
        .expect("Row must exist");
    assert_eq!(loaded.id, 1);
    assert_eq!(loaded.recorded_at, recorded_at.to_offset(UtcOffset::UTC));
    assert_eq!(loaded.payload, payload);
}
