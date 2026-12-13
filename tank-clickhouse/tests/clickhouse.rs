mod connection;
mod init;
mod prepared;

use crate::{
    connection::{connection_settings, prepared_null_reuse, statement_results, url_parameters},
    init::init_clickhouse,
    prepared::bind_composite_live,
};
use std::sync::Mutex;
use tank::{Connection, Driver, PoolConfig};
use tank_clickhouse::{ClickHouseConnection, ClickHouseDriver};
use tank_tests::{execute_tests, init_logs, silent_logs};

static MUTEX: Mutex<()> = Mutex::new(());

#[tokio::test]
pub async fn clickhouse() {
    init_logs();
    let _guard = MUTEX.lock().unwrap();

    let (url, container) = init_clickhouse().await;
    let driver = ClickHouseDriver::new();
    let mut pool = driver
        .connect_pool(url.clone(), PoolConfig::new())
        .await
        .expect("Failed to connect");
    execute_tests(&mut pool).await;
    bind_composite_live(&mut pool).await;
    drop(pool);
    prepared_null_reuse(&url).await;
    url_parameters(&url).await;
    statement_results(&url).await;
    connection_settings(&url).await;
    if let Some(container) = container {
        container
            .rm()
            .await
            .expect("Failed to remove ClickHouse container");
    }
}

#[tokio::test]
async fn wrong_url() {
    init_logs();
    silent_logs! {
        assert!(
            ClickHouseConnection::connect(
                &ClickHouseDriver::new(),
                "postgres://some_value".into(),
            )
            .await
            .is_err()
        );
    }
}
