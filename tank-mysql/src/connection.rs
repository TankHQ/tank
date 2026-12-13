use crate::{MySQLDriver, MySQLQueryable, MySQLTransaction};
use anyhow::{Context as _, anyhow};
use mysql_async::{ClientIdentity, Conn, Opts, OptsBuilder, prelude::Queryable};
use rustls::crypto::{CryptoProvider, aws_lc_rs::default_provider};
use std::{
    borrow::Cow,
    env,
    fmt::{self, Debug},
    path::PathBuf,
};
use tank_core::{Connection, Error, Result, describe_url, impl_executor_transaction};
use url::Url;

/// Connection wrapper used by the MySQL/MariaDB driver.
///
/// Holds the underlying `mysql_async` connection and adapts it to the `tank_core::Connection`/`Executor` APIs.
pub struct MySQLConnection {
    pub(crate) conn: MySQLQueryable<Conn>,
}

pub type MariaDBConnection = MySQLConnection;

impl Connection for MySQLConnection {
    async fn connect(driver: &MySQLDriver, url: Cow<'static, str>) -> Result<Self> {
        let mut url = Self::sanitize_url(driver, url)?;
        let target = describe_url::<MySQLDriver>(&url);
        let make_context = || format!(r#"Connecting to MySQL "{target}""#);
        let mut driver = *driver;
        if url.scheme() == "mariadb" {
            driver.is_mariadb = true;
            // `mysql_async` only accepts the `mysql` scheme.
            url.set_scheme("mysql")
                .map_err(|_| anyhow!("Could not normalize the MariaDB URL scheme"))
                .with_context(make_context)?;
        }
        let take_url_param = |url: &mut Url, key: &str, env_var: &str, remove: bool| {
            let value = url
                .query_pairs()
                .find_map(|(k, v)| if k == key { Some(v) } else { None })
                .map(|v| v.to_string());
            if remove && let Some(..) = value {
                let mut result = url.clone();
                result.set_query(None);
                result
                    .query_pairs_mut()
                    .extend_pairs(url.query_pairs().filter(|(k, _)| k != key));
                *url = result;
            };
            value.or_else(|| env::var(env_var).ok().map(Into::into))
        };
        if CryptoProvider::get_default().is_none() {
            let _ = default_provider().install_default();
        }
        let ssl_ca = take_url_param(&mut url, "ssl_ca", "MYSQL_SSL_CA", true);
        let ssl_cert = take_url_param(&mut url, "ssl_cert", "MYSQL_SSL_CERT", true);
        let ssl_key = take_url_param(&mut url, "ssl_key", "MYSQL_SSL_KEY", true);
        let opts = Opts::from_url(url.as_str()).with_context(make_context)?;
        let mut ssl_opts = opts.ssl_opts().cloned();
        let mut opts = OptsBuilder::from_opts(opts);
        if let Some(ssl_ca) = ssl_ca {
            let ca_path = PathBuf::from(ssl_ca);
            if !ca_path.exists() {
                let error = anyhow!("SSL CA file not found: `{}`", ca_path.to_string_lossy())
                    .context(make_context());
                log::error!("{error:#}");
                return Err(error);
            }
            let certs = vec![ca_path.into()];
            ssl_opts = Some(ssl_opts.unwrap_or_default().with_root_certs(certs));
        }
        match (ssl_cert, ssl_key) {
            (Some(ssl_cert), Some(ssl_key)) => {
                let ssl_cert = PathBuf::from(ssl_cert);
                if !ssl_cert.exists() {
                    let error =
                        anyhow!("SSL CERT file not found: `{}`", ssl_cert.to_string_lossy())
                            .context(make_context());
                    log::error!("{error:#}");
                    return Err(error);
                }
                let ssl_key = PathBuf::from(ssl_key);
                if !ssl_key.exists() {
                    let error = anyhow!("SSL KEY file not found: `{}`", ssl_key.to_string_lossy())
                        .context(make_context());
                    log::error!("{error:#}");
                    return Err(error);
                }
                let identity = ClientIdentity::new(ssl_cert.into(), ssl_key.into());
                ssl_opts = Some(
                    ssl_opts
                        .unwrap_or_default()
                        .with_client_identity(Some(identity)),
                );
            }
            (Some(_), None) => {
                let error = anyhow!("SSL KEY file must be provided when SSL CERT is specified")
                    .context(make_context());
                log::error!("{error:#}");
                return Err(error);
            }
            (None, Some(_)) => {
                let error = anyhow!("SSL CERT file must be provided when SSL KEY is specified")
                    .context(make_context());
                log::error!("{error:#}");
                return Err(error);
            }
            (None, None) => {}
        }
        opts = opts.ssl_opts(ssl_opts);
        let mut connection = Conn::new(opts).await.with_context(make_context)?;
        let max_allowed_packet = match connection.opts().max_allowed_packet() {
            Some(v) => v,
            None => connection
                .query_first::<usize, _>("SELECT @@max_allowed_packet")
                .await
                .map_err(Error::new)
                .and_then(|v| v.context("The server did not return `max_allowed_packet`"))
                .with_context(make_context)?,
        };
        Ok(MySQLConnection {
            conn: MySQLQueryable {
                executor: connection,
                driver,
                max_allowed_packet,
            },
        })
    }

    fn begin(&mut self) -> impl Future<Output = Result<MySQLTransaction<'_>>> + Send {
        MySQLTransaction::new(self)
    }
}

impl_executor_transaction!(MySQLDriver, MySQLConnection, conn);

impl Debug for MySQLConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MySQLConnection")
    }
}
