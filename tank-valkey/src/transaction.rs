use crate::{ValkeyConnection, ValkeyDriver};
use anyhow::anyhow;
use futures::{
    future::Either,
    stream::{self, Stream},
};
use redis::{Cmd, Pipeline};
use std::future;
use tank_core::{AsQuery, Executor, Query, QueryResult, Result, Row, Transaction};

pub struct ValkeyTransaction<'c> {
    pub(crate) connection: &'c mut ValkeyConnection,
    pub(crate) commands: Vec<Cmd>,
}

impl<'c> Transaction<'c> for ValkeyTransaction<'c> {
    async fn commit(self) -> Result<()> {
        let mut pipeline = Pipeline::new();
        for command in self.commands {
            pipeline.add_command(command);
        }
        pipeline
            .query_async(&mut self.connection.connection)
            .await
            .map_err(|e| anyhow!("{e:?}"))
    }

    fn rollback(self) -> impl Future<Output = Result<()>> + Send {
        future::ready(Ok(()))
    }
}

impl Executor for ValkeyTransaction<'_> {
    type Driver = ValkeyDriver;

    fn accepts_multiple_statements(&self) -> bool {
        false
    }

    fn run<'s>(
        &'s mut self,
        query: impl AsQuery<ValkeyDriver> + 's,
    ) -> impl Stream<Item = Result<QueryResult<impl Row + 's>>> + Send {
        let mut query = query.as_query(&self.driver());
        let Query::Prepared(prepared) = query.as_mut() else {
            return Either::Left(stream::once(future::ready(Err(anyhow!(
                "Query is not the expected tank::Query::Prepared variant (Valkey/Redis driver uses prepared)",
            )))));
        };
        if let Some(error) = prepared.error.take() {
            return Either::Left(stream::once(future::ready(Err(error))));
        }
        if !prepared.columns.is_empty() {
            return Either::Left(stream::once(future::ready(Err(anyhow!(
                "Valkey/Redis transactions cannot return rows, reads must run outside the transaction"
            )))));
        }
        self.commands.extend(prepared.commands.iter().cloned());
        Either::Right(stream::empty::<Result<QueryResult>>())
    }
}
