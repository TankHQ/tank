mod init;
mod prepared;

use crate::{init::init_clickhouse, prepared::bind_composite_live};
use std::sync::Mutex;
use tank::{Driver, PoolConfig};
use tank_clickhouse::ClickHouseDriver;
use tank_tests::{execute_tests, init_logs};

static MUTEX: Mutex<()> = Mutex::new(());

#[tokio::test]
pub async fn clickhouse() {
    init_logs();
    let _guard = MUTEX.lock().unwrap();

    let (url, container) = init_clickhouse().await;
    let container = container.expect("Could not launch the ClickHouse container");
    let driver = ClickHouseDriver::new();
    let mut pool = driver
        .connect_pool(url, PoolConfig::new())
        .await
        .expect("Failed to connect");
    execute_tests(&mut pool).await;
    bind_composite_live(&mut pool).await;
    drop(container);
}
