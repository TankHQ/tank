use crate::{YourDBDriver, YourDBPrepared, YourDBTransaction};
use anyhow::anyhow;
use futures::stream::{self, Stream};
use std::borrow::Cow;
use tank_core::{AsQuery, Connection, Executor, QueryResult, Result, Row, RowOwned, describe_url};
use url::Url;

#[derive(Debug)]
pub struct YourDBConnection {
    pub(crate) url: Url,
}

impl Connection for YourDBConnection {
    async fn connect(driver: &YourDBDriver, url: Cow<'static, str>) -> Result<Self> {
        let url = Self::sanitize_url(driver, url)?;
        let make_context = || {
            format!(
                r#"Connecting to YourDB "{}""#,
                describe_url::<YourDBDriver>(&url)
            )
        };
        // Establish connection
        Ok(YourDBConnection { url })
    }

    async fn begin(&mut self) -> Result<YourDBTransaction<'_>> {
        Err(anyhow!("Transactions are not supported by YourDB"))
    }
}

impl Executor for YourDBConnection {
    type Driver = YourDBDriver;

    async fn do_prepare(&mut self, _sql: &str) -> Result<YourDBPrepared> {
        // Return Err if not supported
        Ok(YourDBPrepared::new())
    }

    fn run<'s>(
        &'s mut self,
        query: impl AsQuery<YourDBDriver> + 's,
    ) -> impl Stream<Item = Result<QueryResult<impl Row + 's>>> + Send {
        stream::empty::<Result<QueryResult<RowOwned>>>()
    }
}
