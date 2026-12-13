use crate::{ValkeyDriver, ValkeyTransaction, ValueWrap};
use anyhow::{Context, anyhow};
use async_stream::try_stream;
use futures::stream::{Stream, TryStreamExt};
use redis::{Client, ClientTlsConfig, TlsCertificates, aio::MultiplexedConnection};
use rustls::crypto::{CryptoProvider, aws_lc_rs::default_provider};
use std::{borrow::Cow, fs, future, iter, mem};
use tank_core::{
    AsQuery, Connection, Error, Executor, Query, QueryResult, Result, Row, RowOwned, RowsAffected,
    describe_url, truncate_long,
};

#[derive(Debug)]
pub struct ValkeyConnection {
    driver: ValkeyDriver,
    pub(crate) connection: MultiplexedConnection,
}

pub type RedisConnection = ValkeyConnection;

impl Connection for ValkeyConnection {
    async fn connect(driver: &ValkeyDriver, url: Cow<'static, str>) -> Result<Self>
    where
        Self: Sized,
    {
        if CryptoProvider::get_default().is_none() {
            let _ = default_provider().install_default();
        }
        let url = Self::sanitize_url(driver, url)?;
        let make_context = || {
            format!(
                r#"Connecting to Valkey "{}""#,
                describe_url::<ValkeyDriver>(&url)
            )
        };
        let mut root_cert = None;
        let mut client_cert = None;
        let mut client_key = None;
        for (k, v) in url.query_pairs() {
            match k.as_ref() {
                "sslrootcert" | "ssl_ca" => {
                    root_cert = Some(
                        fs::read(v.as_ref())
                            .with_context(|| format!("Failed to read SSL CA file `{v}`"))
                            .with_context(make_context)?,
                    );
                }
                "sslcert" | "ssl_cert" => {
                    client_cert = Some(
                        fs::read(v.as_ref())
                            .with_context(|| format!("Failed to read SSL certificate file `{v}`"))
                            .with_context(make_context)?,
                    );
                }
                "sslkey" | "ssl_key" => {
                    client_key = Some(
                        fs::read(v.as_ref())
                            .with_context(|| format!("Failed to read SSL private key file `{v}`"))
                            .with_context(make_context)?,
                    );
                }
                _ => {}
            }
        }
        let client_tls = match (client_cert, client_key) {
            (Some(client_cert), Some(client_key)) => Some(ClientTlsConfig {
                client_cert,
                client_key,
            }),
            (Some(_), None) => {
                let error =
                    anyhow!("SSL private key must be provided when SSL certificate is specified")
                        .context(make_context());
                log::error!("{error:#}");
                return Err(error);
            }
            (None, Some(_)) => {
                let error =
                    anyhow!("SSL certificate must be provided when SSL private key is specified")
                        .context(make_context());
                log::error!("{error:#}");
                return Err(error);
            }
            (None, None) => None,
        };
        let client = if root_cert.is_some() || client_tls.is_some() {
            Client::build_with_tls(
                url.as_str(),
                TlsCertificates {
                    client_tls,
                    root_cert,
                },
            )
            .map_err(Error::new)
            .with_context(make_context)?
        } else {
            Client::open(url.as_str()).map_err(Error::new)?
        };
        let connection = client
            .get_multiplexed_async_connection()
            .await
            .map_err(Error::new)
            .with_context(make_context)?;
        Ok(Self {
            driver: *driver,
            connection,
        })
    }

    fn begin(&mut self) -> impl Future<Output = Result<ValkeyTransaction<'_>>> + Send {
        future::ready(Ok(ValkeyTransaction {
            connection: self,
            commands: Default::default(),
        }))
    }
}

impl Executor for ValkeyConnection {
    type Driver = ValkeyDriver;

    fn driver(&self) -> Self::Driver
    where
        Self: Sized,
    {
        self.driver
    }

    fn run<'s>(
        &'s mut self,
        query: impl AsQuery<ValkeyDriver> + 's,
    ) -> impl Stream<Item = Result<QueryResult<impl Row + 's>>> + Send {
        let mut query = query.as_query(&self.driver());
        try_stream! {
            let Query::Prepared(prepared) = query.as_mut() else {
                Err(anyhow!(
                    "Query is not the expected tank::Query::Prepared variant (Valkey/Redis driver uses prepared)",
                ))?;
                return;
            };
            if let Some(error) = prepared.error.take() {
                Err(error)?;
                return;
            }
            if prepared.is_empty() {
                return;
            }
            let pipeline = prepared.make_pipeline();
            let context = || {
                format!(
                    "While executing the query: {}",
                    truncate_long(&format!("{pipeline:?}"))
                )
            };
            let raw_result = pipeline
                .query_async::<redis::Value>(&mut self.connection)
                .await
                .map_err(Error::new)
                .with_context(context)?;
            let results = match raw_result {
                redis::Value::Array(arr) => arr,
                redis::Value::Nil => vec![],
                redis::Value::ServerError(err) => {
                    Err(anyhow!("Valkey/Redis server error: {err}"))
                        .with_context(context)?;
                    return;
                }
                other => {
                    Err(anyhow!(
                        "Unexpected top-level pipeline response: {:?}",
                        other
                    ))
                    .with_context(context)?;
                    return;
                }
            };
            if prepared.columns.is_empty() {
                yield QueryResult::Affected(RowsAffected {
                    rows_affected: None,
                    last_affected_id: None,
                });
                return;
            }
            let mut results = results.into_iter();
            let Some(exists) = results.next() else {
                Err(anyhow!("Missing EXISTS result from Valkey/Redis")).with_context(context)?;
                return;
            };
            if results.len() != prepared.columns.len() {
                Err(anyhow!(
                    "Column/result mismatch: {} columns but {} redis results",
                    prepared.columns.len(),
                    results.len()
                ))
                .with_context(context)?;
                return;
            }
            if matches!(exists, redis::Value::Int(0) | redis::Value::Nil) {
                return;
            }
            let mut labels = Vec::with_capacity(prepared.columns.len());
            let mut values = Vec::with_capacity(prepared.columns.len());
            for (column, mut redis_value) in iter::zip(prepared.columns.iter(), results) {
                labels.push(column.name().into());
                if let (tank_core::Value::Map(..), redis::Value::Array(array)) =
                    (&column.value, &mut redis_value)
                {
                    let mut pairs = array.chunks_exact_mut(2);
                    let map = pairs
                        .by_ref()
                        .filter_map(|pair| match pair {
                            [key, value] => Some((mem::take(key), mem::take(value))),
                            _ => None,
                        })
                        .collect();
                    if !pairs.into_remainder().is_empty() {
                        log::error!("Received an odd number of elements for a map value");
                    }
                    redis_value = redis::Value::Map(map);
                }
                let converted =
                    ValueWrap::decode(redis_value, &column.value).with_context(context)?;
                values.push(converted.0.into_owned());
            }
            let row = QueryResult::Row(RowOwned {
                labels: labels.into(),
                values,
            });
            yield row;
        }
        .inspect_err(|e| log::error!("{e:#}"))
    }
}
