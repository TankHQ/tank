use crate::{YourDBConnection, YourDBDriver};
use anyhow::anyhow;
use tank_core::{Result, Transaction, impl_executor_transaction};

pub struct YourDBTransaction<'c> {
    connection: &'c mut YourDBConnection,
}

impl<'c> Transaction<'c> for YourDBTransaction<'c> {
    async fn commit(self) -> Result<()> {
        Err(anyhow!("Transactions are not supported by YourDB"))
    }
    async fn rollback(self) -> Result<()> {
        Err(anyhow!("Transactions are not supported by YourDB"))
    }
}

impl_executor_transaction!(YourDBDriver, YourDBTransaction<'c>, connection);
