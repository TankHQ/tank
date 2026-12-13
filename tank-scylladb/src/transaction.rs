use crate::{ScyllaDBConnection, ScyllaDBDriver, ScyllaDBPrepared, ValueWrap};
use anyhow::Context;
use futures::{
    future::Either,
    stream::{self, Stream},
};
use scylla::statement::batch::Batch;
use std::future;
use tank_core::{
    AnyQuery, AsEntity, AsQuery, Driver, Entity, Error, Executor, Query, QueryResult, RawQuery,
    Result, Row, RowsAffected, Sql, SqlWriter, Transaction, truncate_long,
};

/// Transaction abstraction for ScyllaDB/Cassandra batches.
///
/// Collects batch statements and parameters and executes them on commit. Please note this is a different behavior
/// compared to traditional transactions as ScyllaDB/Cassandra do not support multi-statement transactions natively.
pub struct ScyllaDBTransaction<'c> {
    pub(crate) connection: &'c mut ScyllaDBConnection,
    pub(crate) batch: Batch,
    pub(crate) params: Vec<Vec<ValueWrap>>,
}

impl ScyllaDBTransaction<'_> {
    pub async fn execute_batch(self) -> Result<RowsAffected> {
        let result = self
            .connection
            .session
            .batch(&self.batch, self.params)
            .await
            .map_err(Error::new)?;
        result
            .result_not_rows()
            .context("Batches can contain only INSERT, UPDATE and DELETE statements")
            .map(|_| Default::default())
    }
}

impl<'c> Transaction<'c> for ScyllaDBTransaction<'c> {
    async fn commit(self) -> Result<()> {
        self.connection
            .session
            .batch(&self.batch, self.params)
            .await
            .map(|_| ())
            .map_err(Error::new)
    }

    async fn rollback(self) -> Result<()> {
        // Nothing to do, the batch is executed on commit in ScyllaDB/Cassandra which means nothing was sent so far
        Ok(())
    }
}

impl Executor for ScyllaDBTransaction<'_> {
    type Driver = ScyllaDBDriver;

    fn driver(&self) -> Self::Driver {
        self.connection.driver
    }

    fn accepts_multiple_statements(&self) -> bool {
        false
    }

    fn batch_size(&self) -> usize {
        self.connection.batch_size
    }

    async fn do_prepare(&mut self, sql: &str) -> Result<ScyllaDBPrepared> {
        let make_context = || format!("While preparing the query:\n{}", truncate_long(sql));
        let statement = self
            .connection
            .session
            .prepare(sql)
            .await
            .with_context(make_context)?;
        Ok(ScyllaDBPrepared::new(statement))
    }

    fn run<'s>(
        &'s mut self,
        query: impl AsQuery<ScyllaDBDriver> + 's,
    ) -> impl Stream<Item = Result<QueryResult<impl Row + 's>>> + Send {
        let mut query = query.as_query(&self.driver());
        let context = format!(
            "While running the query (appending a statement to a ScyllaDB/Cassandra batch):\n{:?}",
            query.as_mut()
        );
        match query.as_mut() {
            Query::Raw(RawQuery(sql)) => {
                self.params.push(Default::default());
                self.batch.append_statement(sql.as_str());
            }
            Query::Prepared(prepared) => {
                self.params
                    .push(match prepared.take_params().context(context) {
                        Ok(v) => v,
                        Err(e) => {
                            return Either::Left(stream::once(future::ready(Err(e))));
                        }
                    });
                self.batch.append_statement(prepared.statement.clone());
            }
        }
        Either::Right(stream::empty::<Result<QueryResult>>())
    }

    async fn append<It>(&mut self, entities: It) -> Result<RowsAffected>
    where
        It: IntoIterator + Send,
        It::IntoIter: Send,
        It::Item: AsEntity,
    {
        let writer = self.driver().sql_writer();
        let mut query = AnyQuery::default();
        // Use a match loop so `entity` is scoped to the `Some` arm and is provably
        // dead before the `.await`, keeping `It::Item: Send` out of the requirements.
        let mut iter = entities.into_iter();
        loop {
            match iter.next() {
                None => break,
                Some(entity) => {
                    writer.write_insert(
                        &mut query,
                        Sql()
                            .insert_into(<It::Item as AsEntity>::Entity::table())
                            .values([entity.as_entity()]),
                    );
                    // entity dropped here at end of Some arm.
                }
            }
            let mut q = query.into_query(self.driver());
            self.execute(&mut q).await?;
            query = q.into();
            query.clear();
        }
        Ok(Default::default())
    }
}
