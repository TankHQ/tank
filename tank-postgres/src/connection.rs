use crate::{
    PostgresDriver, PostgresPrepared, PostgresTransaction, TankParam, TankStmt,
    rows::{PostgresResults, PostgresRows, PostgresStream},
    stream::ConnectionStream,
};
use anyhow::{Context, anyhow};
use futures::stream::Stream;
use std::{
    borrow::Cow,
    env,
    fmt::{self, Debug, Formatter},
    future::Future,
};
use tank_core::{
    AsQuery, Connection, Error, Executor, Query, QueryResult, Result, Row, RowLabels, RowsAffected,
    describe_url,
};
use url::Url;
use wtx::{
    database::{
        DbClient as _, Records as _,
        client::postgres::{ClientBuffer, Config, PostgresClient, PostgresRecords},
    },
    net::Uri,
    rng::{ChaCha20, CryptoSeedableRng as _},
    tls::{PlaintextCtx, TlsConfig, TlsConnector},
};
#[cfg(feature = "tls")]
use {
    rustls::{
        ClientConfig, RootCertStore,
        crypto::{CryptoProvider, aws_lc_rs::default_provider},
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
    },
    std::{
        fs,
        path::{Path, PathBuf},
        sync::Arc,
    },
};

/// Concrete `wtx` client type used by this driver.
pub(crate) type WtxClient = PostgresClient<wtx::Error, ConnectionStream, PlaintextCtx>;

/// PostgreSQL connection backed by `wtx`.
pub struct PostgresConnection {
    pub(crate) client: WtxClient,
    /// Cached column labels of the current statement, reused while consecutive
    /// queries share the same column set.
    pub(crate) labels: RowLabels,
}

impl PostgresConnection {
    #[cfg(feature = "tls")]
    fn read_certificates(path: &Path) -> Result<Vec<CertificateDer<'static>>> {
        let pem = fs::read(path)
            .with_context(|| format!("Could not read certificate file {}", path.display()))?;
        let certificates = CertificateDer::pem_slice_iter(&pem)
            .collect::<std::result::Result<Vec<_>, _>>()
            .with_context(|| format!("Invalid PEM certificate file {}", path.display()))?;
        if certificates.is_empty() {
            return Err(anyhow!("No certificates in {}", path.display()));
        }
        Ok(certificates)
    }

    #[cfg(feature = "tls")]
    fn tls_config(
        root: Option<String>,
        cert: Option<String>,
        key: Option<String>,
    ) -> Result<ClientConfig> {
        let mut roots = RootCertStore::empty();
        let native = rustls_native_certs::load_native_certs();
        roots.add_parsable_certificates(native.certs);
        let root_path = PathBuf::from(root.as_deref().unwrap_or("~/.postgresql/root.crt"));
        if root.is_some() || root_path.exists() {
            for certificate in Self::read_certificates(&root_path)? {
                roots.add(certificate)?;
            }
        }
        let provider = CryptoProvider::get_default()
            .cloned()
            .unwrap_or_else(|| Arc::new(default_provider()));
        let builder = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()?
            .with_root_certificates(roots);
        let cert_path = PathBuf::from(cert.as_deref().unwrap_or("~/.postgresql/postgresql.crt"));
        let key_path = PathBuf::from(key.as_deref().unwrap_or("~/.postgresql/postgresql.key"));
        match (
            cert.is_some() || cert_path.exists(),
            key.is_some() || key_path.exists(),
        ) {
            (false, false) => Ok(builder.with_no_client_auth()),
            (true, true) => {
                let certificates = Self::read_certificates(&cert_path)?;
                let key = PrivateKeyDer::from_pem_file(&key_path)
                    .with_context(|| format!("Invalid private key file {}", key_path.display()))?;
                Ok(builder.with_client_auth_cert(certificates, key)?)
            }
            _ => Err(anyhow!(
                "Both sslcert and sslkey are required for client authentication"
            )),
        }
    }

    /// Rebuilds a wtx-acceptable URI: wtx only understands `application_name` and
    /// `channel_binding` query params, so tank-specific ones (`sslmode`, cert
    /// paths, etc.) are stripped.
    fn sanitize_wtx_uri(url: &Url) -> String {
        let mut url = url.clone();
        let kept: Vec<(String, String)> = url
            .query_pairs()
            .filter(|(k, _)| k == "application_name" || k == "channel_binding")
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();
        url.set_query(None);
        if !kept.is_empty() {
            let mut pairs = url.query_pairs_mut();
            for (k, v) in kept {
                pairs.append_pair(&k, &v);
            }
        }
        url.to_string()
    }

    #[inline]
    fn prepare_query(query: &mut Query<PostgresDriver>) -> Result<(&str, &[TankParam])> {
        match query {
            Query::Raw(raw) => Ok((&raw.0, &[])),
            Query::Prepared(prepared) => {
                if let Err(e) = prepared.encode_params() {
                    return Err(Self::query_error(e, query));
                }
                Ok((&prepared.sql, &prepared.encoded_params))
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn query_error(e: Error, query: &Query<PostgresDriver>) -> Error {
        let error = e.context(format!("While running the query:\n{query}"));
        log::error!("{error:#}");
        error
    }

    #[cold]
    #[inline(never)]
    fn rebuild_labels(labels: &mut RowLabels, records: &PostgresRecords<'_, wtx::Error>) {
        *labels = records
            .columns()
            .map(|(name, _)| name.to_string())
            .collect();
    }

    #[inline]
    fn prepare_labels(labels: &mut RowLabels, records: &PostgresRecords<'_, wtx::Error>) {
        let columns = records.columns();
        if columns.len() != labels.len()
            || !columns
                .zip(labels.iter())
                .all(|((name, _), label)| name == label)
        {
            Self::rebuild_labels(labels, records);
        }
    }

    /// Runs one statement through the typed protocol, decoding with full type
    /// information.
    ///
    /// The returned view borrows both the client (whose read buffer holds the
    /// row bytes) and the cached labels, and decodes each value lazily.
    #[inline]
    pub(crate) async fn run_prepared<'s>(
        &'s mut self,
        sql: &str,
        params: &[TankParam],
    ) -> Result<PostgresResults<'s>> {
        let records = self
            .client
            .execute_stmt_many(TankStmt::new(sql, params), params, |_| Ok(()))
            .await
            .map_err(Error::new)?;
        Ok(if records.columns().len() > 0 || records.len() > 0 {
            Self::prepare_labels(&mut self.labels, &records);
            PostgresResults::rows(PostgresRows::new(records, &self.labels))
        } else {
            PostgresResults::affected(RowsAffected {
                rows_affected: Some(records.affected_rows()),
                last_affected_id: None,
            })
        })
    }

    #[inline]
    pub(crate) async fn fetch_prepared<'s>(
        &'s mut self,
        sql: &str,
        params: &[TankParam],
    ) -> Result<PostgresRows<'s>> {
        let records = self
            .client
            .execute_stmt_many(TankStmt::new(sql, params), params, |_| Ok(()))
            .await
            .map_err(Error::new)?;
        Self::prepare_labels(&mut self.labels, &records);
        Ok(PostgresRows::new(records, &self.labels))
    }
}

impl Connection for PostgresConnection {
    async fn connect(driver: &PostgresDriver, url: Cow<'static, str>) -> Result<Self> {
        let url = Self::sanitize_url(driver, url)?;
        let target = describe_url::<PostgresDriver>(&url);
        let make_context = || format!(r#"Connecting to Postgres "{target}""#);
        let take_param = |key: &str, env_var: &str| {
            url.query_pairs()
                .find_map(|(k, v)| (k == key).then(|| v.into_owned()))
                .or_else(|| env::var(env_var).ok())
        };
        let sslmode = take_param("sslmode", "PGSSLMODE").unwrap_or_else(|| "disable".into());
        let host = url.host_str().unwrap_or("localhost").to_string();
        let port = url.port().unwrap_or(5432);
        let stream = if sslmode == "disable" {
            ConnectionStream::connect_plain(&host, port)
                .await
                .with_context(make_context)?
        } else {
            #[cfg(feature = "tls")]
            {
                let config = Self::tls_config(
                    take_param("sslrootcert", "PGSSLROOTCERT"),
                    take_param("sslcert", "PGSSLCERT"),
                    take_param("sslkey", "PGSSLKEY"),
                )
                .with_context(make_context)?;
                ConnectionStream::connect_tls(&host, port, config)
                    .await
                    .with_context(make_context)?
            }
            #[cfg(not(feature = "tls"))]
            {
                return Err(anyhow!(
                    "TLS is not enabled for this build of tank-postgres (sslmode={sslmode})"
                )
                .context(make_context()));
            }
        };
        let mut rng = ChaCha20::from_std_random().map_err(Error::new)?;
        let client_buffer = ClientBuffer::new(usize::MAX, &mut rng);
        // The URI is rebuilt without tank-specific query params that wtx would reject.
        let wtx_uri = Self::sanitize_wtx_uri(&url);
        let uri = Uri::new(wtx_uri.as_str());
        let config = Config::from_uri(&uri).map_err(Error::new)?;
        let tls_connector = TlsConnector::new(TlsConfig::plaintext(), rng, stream, uri);
        let client = PostgresClient::connect(client_buffer, &config, tls_connector)
            .await
            .map_err(Error::new)
            .with_context(make_context)?;
        Ok(Self {
            client,
            labels: Default::default(),
        })
    }

    fn begin(&mut self) -> impl Future<Output = Result<PostgresTransaction<'_>>> + Send {
        PostgresTransaction::new(self)
    }
}

impl Executor for PostgresConnection {
    type Driver = PostgresDriver;

    /// Postgres' extended protocol rejects multi-command strings, so tank
    /// issues each statement separately (see `Entity::create_table`).
    fn accepts_multiple_statements(&self) -> bool {
        false
    }

    async fn do_prepare(&mut self, sql: &str) -> Result<PostgresPrepared> {
        let sql = sql.trim_end().trim_end_matches(';').to_string();
        // `wtx` prepares lazily on first execution, keyed by the statement hash,
        // so a prepared handle only needs to carry the SQL and bound parameters.
        Ok(PostgresPrepared::new(sql))
    }

    fn run<'s>(
        &'s mut self,
        query: impl AsQuery<PostgresDriver> + 's,
    ) -> impl Stream<Item = Result<QueryResult<impl Row + 's>>> + Send {
        let mut query = query.as_query(&self.driver());
        PostgresStream::new(async move {
            let (sql, params) = Self::prepare_query(query.as_mut())?;
            self.run_prepared(sql, params)
                .await
                .map_err(|e| Self::query_error(e, query.as_mut()))
        })
    }

    fn fetch<'s>(
        &'s mut self,
        query: impl AsQuery<PostgresDriver> + 's,
    ) -> impl Stream<Item = Result<impl Row + 's>> + Send {
        let mut query = query.as_query(&self.driver());
        PostgresStream::new(async move {
            let (sql, params) = Self::prepare_query(query.as_mut())?;
            self.fetch_prepared(sql, params)
                .await
                .map_err(|e| Self::query_error(e, query.as_mut()))
        })
    }
}

impl Debug for PostgresConnection {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresConnection").finish()
    }
}
