mod init;

use crate::init::{execute_tests, init_cassandra};
use std::sync::Mutex;
use tank::{Driver, PoolConfig};
use tank_scylladb::CassandraDriver;
use tank_tests::init_logs;

static MUTEX: Mutex<()> = Mutex::new(());

#[tokio::test]
pub async fn cassandra() {
    init_logs();
    let _guard = MUTEX.lock().unwrap();

    // Unencrypted
    let (url, container) = init_cassandra(false).await;
    let driver = CassandraDriver::new();
    let mut pool = driver
        .connect_pool(url, PoolConfig::new())
        .await
        .expect("Failed to connect");
    execute_tests(&mut pool).await;
    drop(pool);
    if let Some(container) = container {
        container
            .rm()
            .await
            .expect("Failed to remove Cassandra container");
    }

    // SSL
    let (ssl_url, container) = init_cassandra(true).await;
    let driver = CassandraDriver::new();
    let mut pool = driver
        .connect_pool(ssl_url, PoolConfig::new())
        .await
        .expect("Failed to connect");
    execute_tests(&mut pool).await;
    drop(pool);
    if let Some(container) = container {
        container
            .rm()
            .await
            .expect("Failed to remove Cassandra SSL container");
    }
}
