#![allow(dead_code)]
use serde_json::{Value as JsonValue, json};
use std::collections::HashMap;
use tank::{ConnectionPool, Driver, Entity, Executor, expr};

#[derive(Entity, Debug, PartialEq)]
#[tank(name = "prepared_json_items")]
struct PreparedJsonItem {
    #[tank(primary_key)]
    id: i32,
    payload: JsonValue,
    numbers: Vec<i32>,
    pair: [i32; 2],
    labels: HashMap<String, i32>,
}

pub(crate) async fn prepared<D: Driver>(pool: &mut impl ConnectionPool<D>) {
    let mut connection = pool
        .get()
        .await
        .expect("Could not get a connection from the pool");

    PreparedJsonItem::drop_table(&mut connection, true, false)
        .await
        .unwrap();
    PreparedJsonItem::create_table(&mut connection, true, true)
        .await
        .unwrap();

    let payload = json!({"k": "v", "n": 42});
    let numbers = vec![10_i32, 20, 30];
    let pair = [7_i32, 8];
    let labels = HashMap::from([("alpha".to_string(), 1_i32), ("beta".to_string(), 2)]);

    let mut prepared = connection
        .prepare(
            "INSERT INTO `prepared_json_items` (`id`, `payload`, `numbers`, `pair`, `labels`) VALUES (?, ?, ?, ?, ?)",
        )
        .await
        .unwrap();
    prepared.bind(1_i32).unwrap();
    prepared.bind(payload.clone()).unwrap();
    prepared.bind(numbers.clone()).unwrap();
    prepared.bind(pair).unwrap();
    prepared.bind(labels.clone()).unwrap();
    connection.execute(&mut prepared).await.unwrap();

    let loaded = PreparedJsonItem::find_one(&mut connection, expr!(PreparedJsonItem::id == 1))
        .await
        .unwrap()
        .expect("Row must exist");
    assert_eq!(
        loaded,
        PreparedJsonItem {
            id: 1,
            payload,
            numbers,
            pair,
            labels,
        }
    );
}
