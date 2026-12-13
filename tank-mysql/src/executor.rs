use crate::{MySQLDriver, MySQLPrepared, RowWrap};
use async_stream::try_stream;
use futures::stream::{Stream, StreamExt, TryStreamExt};
use std::{cmp::min, sync::Arc};
use tank_core::{AsQuery, Error, Executor, MAX_BATCH_SIZE, Query, RawQuery, Result, Row};

pub(crate) struct MySQLQueryable<T: mysql_async::prelude::Queryable> {
    pub(crate) executor: T,
    pub(crate) driver: MySQLDriver,
    pub(crate) max_allowed_packet: usize,
}

impl<T: mysql_async::prelude::Queryable + Send> Executor for MySQLQueryable<T> {
    type Driver = MySQLDriver;

    fn driver(&self) -> MySQLDriver {
        self.driver
    }

    fn batch_size(&self) -> usize {
        min(self.max_allowed_packet / 4 * 3, MAX_BATCH_SIZE)
    }

    async fn do_prepare(&mut self, sql: &str) -> Result<MySQLPrepared> {
        Ok(MySQLPrepared::new(self.executor.prep(sql).await?))
    }

    fn run<'s>(
        &'s mut self,
        query: impl AsQuery<MySQLDriver> + 's,
    ) -> impl Stream<Item = Result<tank_core::QueryResult<impl Row + 's>>> + Send {
        let mut query = query.as_query(&self.driver());
        let context = Arc::new(format!("While running the query:\n{}", query.as_mut()));
        try_stream! {
            match query.as_mut() {
                Query::Raw(RawQuery(sql)) => {
                    let mut result = self.executor.query_iter(sql.as_str()).await?;
                    let mut rows = 0;
                    while let Some(mut stream) = result.stream::<RowWrap>().await? {
                        while let Some(row) = stream.next().await.transpose()? {
                            rows += 1;
                            yield tank_core::QueryResult::Row(row.0)
                        }
                    }
                    let affected = result.affected_rows();
                    if rows == 0 && affected > 0 {
                        yield tank_core::QueryResult::Affected(tank_core::RowsAffected {
                            rows_affected: Some(affected),
                            last_affected_id: result.last_insert_id().map(|v| v as _),
                        });
                    }
                }
                Query::Prepared(prepared) => {
                    let params = prepared.take_params()?;
                    let mut stream = self
                        .executor
                        .exec_stream::<RowWrap, _, _>(&prepared.statement, params)
                        .await?;
                    while let Some(row) = stream.next().await.transpose()? {
                        yield row.0.into()
                    }
                }
            }
        }
        .map_err(move |e: Error| {
            let error = e.context(context.clone());
            log::error!("{error:#}");
            error
        })
    }
}
