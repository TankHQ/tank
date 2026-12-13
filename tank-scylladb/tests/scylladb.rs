mod connection;
mod init;

use crate::{
    connection::check_url_parameters,
    init::{execute_tests, init_scylladb},
};
use std::sync::Mutex;
use tank::{Driver, PoolConfig};
use tank_scylladb::ScyllaDBDriver;
use tank_tests::init_logs;

static MUTEX: Mutex<()> = Mutex::new(());

#[tokio::test]
pub async fn scylladb() {
    init_logs();
    let _guard = MUTEX.lock().unwrap();

    // Unencrypted
    let (url, container) = init_scylladb(false).await;
    let driver = ScyllaDBDriver::new();
    let mut pool = driver
        .connect_pool(url.clone(), PoolConfig::new())
        .await
        .expect("Failed to connect");
    execute_tests(&mut pool).await;
    drop(pool);
    check_url_parameters(&url).await;
    if let Some(container) = container {
        container
            .rm()
            .await
            .expect("Failed to remove ScyllaDB container");
    }

    // SSL
    let (url, container) = init_scylladb(true).await;
    let driver = ScyllaDBDriver::new();
    let mut pool = driver
        .connect_pool(url.clone(), PoolConfig::new())
        .await
        .expect("Failed to connect");
    execute_tests(&mut pool).await;
    drop(pool);
    check_url_parameters(&url).await;
    if let Some(container) = container {
        container
            .rm()
            .await
            .expect("Failed to remove ScyllaDB SSL container");
    }
}
