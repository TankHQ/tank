mod init;

use crate::init::init_scylladb;
use std::pin::pin;
use tank::{
    ConnectionPool, Driver, Entity, Executor, PoolConfig, QueryResult, expr, stream::TryStreamExt,
};
use tank_scylladb::ScyllaDBDriver;
use tank_tests::init_logs;

#[derive(Entity, Debug, PartialEq)]
#[tank(name = "paged_items", primary_key = (Self::partition, Self::seq))]
struct PagedItem {
    partition: i32,
    seq: i32,
    payload: String,
}

#[tokio::test]
async fn paged_prepared_run() {
    init_logs();

    let (url, container) = init_scylladb(false).await;
    let driver = ScyllaDBDriver::new();
    let pool = driver
        .connect_pool(url, PoolConfig::new())
        .await
        .expect("Failed to connect");
    let mut conn = pool.get().await.expect("Failed to get connection");

    PagedItem::drop_table(conn.as_mut(), true, false)
        .await
        .unwrap();
    PagedItem::create_table(conn.as_mut(), true, true)
        .await
        .unwrap();
    let padding = "x".repeat(1_024);
    let rows: Vec<PagedItem> = (0..1_500)
        .map(|seq| PagedItem {
            partition: 1,
            seq,
            payload: padding.clone(),
        })
        .collect();
    PagedItem::insert_many(conn.as_mut(), &rows).await.unwrap();

    let mut prepared =
        PagedItem::prepare_find(conn.as_mut(), expr!(PagedItem::partition == ?), None)
            .await
            .unwrap();
    prepared.bind(1_i32).unwrap();

    let mut count = 0usize;
    let mut stream = pin!(conn.run(&mut prepared));
    while let Some(item) = stream
        .try_next()
        .await
        .expect("Multi-page prepared run failed")
    {
        if let QueryResult::Row(row) = item {
            let _ = PagedItem::from_row(row).unwrap();
            count += 1;
        }
    }
    assert_eq!(count, 1_500);
    drop(container);
}
