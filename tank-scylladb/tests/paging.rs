#![allow(dead_code)]
use futures::stream::TryStreamExt;
use std::pin::pin;
use tank::{ConnectionPool, Driver, Entity, Executor, QueryResult, expr};

#[derive(Entity, Debug, PartialEq)]
#[tank(name = "paged_items", primary_key = (Self::partition, Self::seq))]
struct PagedItem {
    partition: i32,
    seq: i32,
    payload: String,
}

pub(crate) async fn paging<D: Driver>(pool: &mut impl ConnectionPool<D>) {
    let mut connection = pool
        .get()
        .await
        .expect("Could not get a connection from the pool");

    PagedItem::drop_table(&mut connection, true, false)
        .await
        .unwrap();
    PagedItem::create_table(&mut connection, true, true)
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
    PagedItem::insert_many(&mut connection, &rows)
        .await
        .unwrap();

    let mut prepared =
        PagedItem::prepare_find(&mut connection, expr!(PagedItem::partition == ?), None)
            .await
            .unwrap();
    prepared.bind(1_i32).unwrap();

    let mut count = 0usize;
    let mut stream = pin!(connection.run(&mut prepared));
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
}
