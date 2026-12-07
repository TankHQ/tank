use crate::{Driver, ErrorContext, Executor, Result, truncate_long};
use anyhow::anyhow;
use std::{
    borrow::Cow,
    future::{self, Future},
};
use url::Url;

/// A live database handle capable of executing queries and spawning transactions.
///
/// Extends [`Executor`] with connection and transaction management.
///
/// # Lifecycle
/// - `connect` creates (or fetches) an underlying connection.
///     It may eagerly establish network I/O. Always await it.
/// - `begin` starts a transaction scope.
///     Commit/rollback MUST be awaited to guarantee resource release.
pub trait Connection: Executor {
    /// Validates and normalizes the connection URL, handling special cases like in-memory databases.
    fn sanitize_url(_driver: &Self::Driver, mut url: Cow<'static, str>) -> Result<Url>
    where
        Self: Sized,
    {
        const MEMORY: &str = ":memory:";
        let mut in_memory = false;
        if let Some((scheme, host)) = url.split_once("://")
            && let Some(rest) = host.strip_prefix(MEMORY)
        {
            url = format!("{scheme}://localhost{rest}").into();
            in_memory = true;
        }
        let make_context = || {
            format!(
                r#"While parsing the connection URL "{}""#,
                truncate_long(&url)
            )
        };
        let mut result = Url::parse(&url)
            .with_context(make_context)
            .inspect_err(|e| log::error!("{e:#}"))?;
        if in_memory {
            result.query_pairs_mut().append_pair("mode", "memory");
        }
        let names = <Self::Driver as Driver>::NAME;
        if !names.iter().any(|name| {
            url.strip_prefix(name)
                .is_some_and(|rest| rest.starts_with("://"))
        }) {
            return Err(anyhow!(
                r#"Must start with {}"#,
                names
                    .iter()
                    .map(|name| format!(r#""{name}://""#))
                    .collect::<Vec<_>>()
                    .join(" or ")
            ))
            .with_context(make_context)
            .inspect_err(|e| log::error!("{e:#}"));
        }
        Ok(result)
    }

    /// Establishes a connection (or pool) to the database specified by the URL.
    ///
    /// Implementations may perform I/O or validation during `connect`.
    /// Callers should treat this as a potentially expensive operation.
    fn connect(
        driver: &Self::Driver,
        url: Cow<'static, str>,
    ) -> impl Future<Output = Result<<Self::Driver as Driver>::Connection>> + Send
    where
        Self: Sized;

    /// Starts a new transaction on this connection.
    ///
    /// Must await `commit` or `rollback` to finalize the scope and release resources.
    fn begin(
        &mut self,
    ) -> impl Future<Output = Result<<Self::Driver as Driver>::Transaction<'_>>> + Send;

    /// Closes the connection and releases any session resources.
    fn disconnect(self) -> impl Future<Output = Result<()>> + Send
    where
        Self: Sized,
    {
        future::ready(Ok(()))
    }
}

impl<S: Connection> Connection for &mut S {
    fn connect(
        driver: &Self::Driver,
        url: Cow<'static, str>,
    ) -> impl Future<Output = Result<<Self::Driver as Driver>::Connection>> + Send
    where
        Self: Sized,
    {
        S::connect(driver, url)
    }

    fn begin(
        &mut self,
    ) -> impl Future<Output = Result<<Self::Driver as Driver>::Transaction<'_>>> + Send {
        (**self).begin()
    }

    fn disconnect(self) -> impl Future<Output = Result<()>> + Send
    where
        Self: Sized,
    {
        future::ready(Err(anyhow!(
            "Cannot disconnect using `&mut Connection`, use the actual object.",
        )))
    }
}
