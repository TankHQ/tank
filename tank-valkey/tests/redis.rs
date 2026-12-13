mod init;

use crate::init::{execute_tests, init_redis};
use std::sync::Mutex;
use tank::{Driver, PoolConfig};
use tank_tests::init_logs;
use tank_valkey::RedisDriver;

static MUTEX: Mutex<()> = Mutex::new(());

#[tokio::test]
pub async fn redis() {
    init_logs();
    let _guard = MUTEX.lock().unwrap();

    // Unencrypted
    let (url, container) = init_redis(false).await;
    {
        let driver = RedisDriver::default();
        let mut pool = driver
            .connect_pool(url.clone(), PoolConfig::new())
            .await
            .expect("Failed to connect");
        execute_tests(&mut pool)
            .await
            .expect("A tank-tests test failed");
    }
    {
        let driver = RedisDriver::new(".", false);
        let mut pool = driver
            .connect_pool(url.clone(), PoolConfig::new())
            .await
            .expect("Failed to connect");
        execute_tests(&mut pool)
            .await
            .expect("A tank-tests test failed");
    }
    if let Some(container) = container {
        container
            .rm()
            .await
            .expect("Failed to remove Redis container");
    }

    // SSL
    let (ssl_url, container) = init_redis(true).await;
    {
        let driver = RedisDriver::default();
        let mut pool = driver
            .connect_pool(ssl_url.clone(), PoolConfig::new())
            .await
            .expect("Failed to connect");
        execute_tests(&mut pool)
            .await
            .expect("A tank-tests test failed");
    }
    {
        let driver = RedisDriver::new(".", false);
        let mut pool = driver
            .connect_pool(ssl_url.clone(), PoolConfig::new())
            .await
            .expect("Failed to connect");
        execute_tests(&mut pool)
            .await
            .expect("A tank-tests test failed");
    }
    if let Some(container) = container {
        container
            .rm()
            .await
            .expect("Failed to remove Redis SSL container");
    }
}
