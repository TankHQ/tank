use crate::{PostgresConnection, PostgresDriver, PostgresPrepared};
use futures::stream::Stream;
use std::future::Future;
use tank_core::{AsQuery, Error, Executor, QueryResult, Result, Row, Transaction};
use wtx::database::DbClient as _;

/// Postgres transaction.
///
/// `wtx` has no dedicated transaction object, so this holds a mutable borrow of
/// the connection and issues `BEGIN`, `COMMIT`, and `ROLLBACK` explicitly.
pub struct PostgresTransaction<'c> {
    pub(crate) connection: &'c mut PostgresConnection,
}

impl<'c> PostgresTransaction<'c> {
    pub(crate) async fn new(connection: &'c mut PostgresConnection) -> Result<Self> {
        connection
            .client
            .execute_ignored("BEGIN")
            .await
            .map_err(Error::new)
            .inspect_err(|e| log::error!("{e:#}"))?;
        Ok(Self { connection })
    }
}

impl<'c> Transaction<'c> for PostgresTransaction<'c> {
    fn commit(self) -> impl Future<Output = Result<()>> + Send {
        async move {
            self.connection
                .client
                .execute_ignored("COMMIT")
                .await
                .map_err(Error::new)
                .inspect_err(|e| log::error!("{e:#}"))
        }
    }

    fn rollback(self) -> impl Future<Output = Result<()>> + Send {
        async move {
            self.connection
                .client
                .execute_ignored("ROLLBACK")
                .await
                .map_err(Error::new)
                .inspect_err(|e| log::error!("{e:#}"))
        }
    }
}

impl Executor for PostgresTransaction<'_> {
    type Driver = PostgresDriver;

    fn accepts_multiple_statements(&self) -> bool {
        false
    }

    fn do_prepare(&mut self, sql: &str) -> impl Future<Output = Result<PostgresPrepared>> + Send {
        self.connection.do_prepare(sql)
    }

    fn run<'s>(
        &'s mut self,
        query: impl AsQuery<PostgresDriver> + 's,
    ) -> impl Stream<Item = Result<QueryResult<impl Row + 's>>> + Send {
        self.connection.run(query)
    }

    fn fetch<'s>(
        &'s mut self,
        query: impl AsQuery<PostgresDriver> + 's,
    ) -> impl Stream<Item = Result<impl Row + 's>> + Send {
        self.connection.fetch(query)
    }
}
