use crate::{AnyQuery, ColumnDef, Driver, Result, TableRef};
use anyhow::anyhow;
use proc_macro2::TokenStream;
use quote::{ToTokens, TokenStreamExt, quote};
use rust_decimal::Decimal;
use std::{
    borrow::Cow,
    cmp::min,
    collections::BTreeMap,
    ffi::{CStr, CString, c_char},
    fmt::{self, Display, Write},
    hint, iter, ptr,
};
use syn::Path;
use url::Url;

pub const MAX_BATCH_SIZE: usize = 15 << 20; // 15 MiB

#[derive(Clone)]
/// Iterator adapter for two types.
pub enum EitherIterator<A, B>
where
    A: Iterator,
    B: Iterator<Item = A::Item>,
{
    Left(A),
    Right(B),
}

impl<A, B> Iterator for EitherIterator<A, B>
where
    A: Iterator,
    B: Iterator<Item = A::Item>,
{
    type Item = A::Item;
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Left(a) => a.next(),
            Self::Right(b) => b.next(),
        }
    }
}

/// Quote a `BTreeMap<K, V>` into tokens.
pub fn quote_btree_map<K: ToTokens, V: ToTokens>(value: &BTreeMap<K, V>) -> TokenStream {
    let mut tokens = TokenStream::new();
    for (k, v) in value {
        let ks = k.to_token_stream();
        let vs = v.to_token_stream();
        tokens.append_all(quote! {
            (#ks, #vs),
        });
    }
    quote! {
        ::std::collections::BTreeMap::from([
            #tokens
        ])
    }
}

/// Quote a `Cow<T>` preserving borrowed vs owned status for generated code.
pub fn quote_cow<T: ToOwned + ToTokens + ?Sized>(value: &Cow<T>) -> TokenStream
where
    <T as ToOwned>::Owned: ToTokens,
{
    match value {
        Cow::Borrowed(v) => quote! { ::std::borrow::Cow::Borrowed(#v) },
        Cow::Owned(v) => quote! { ::std::borrow::Cow::Owned(#v) },
    }
}

/// Borrows a `Cow<'_, str>` as `&str`, usable in constant functions.
pub(crate) const fn cow_str<'a, 'b: 'a>(value: &'a Cow<'b, str>) -> &'a str {
    match value {
        Cow::Borrowed(value) => value,
        Cow::Owned(value) => value.as_str(),
    }
}

/// Quote an `Option<T>` into tokens.
pub fn quote_option<T: ToTokens>(value: &Option<T>) -> TokenStream {
    match value {
        None => quote! { None },
        Some(v) => quote! { Some(#v) },
    }
}

/// Determine if the trailing segments of a `syn::Path` match the expected identifiers.
pub fn matches_path(path: &Path, expect: &[&str]) -> bool {
    let len = min(path.segments.len(), expect.len());
    path.segments
        .iter()
        .rev()
        .take(len)
        .map(|v| &v.ident)
        .eq(expect.iter().rev().take(len))
}

/// Write an iterator of items separated by a delimiter into a string.
pub fn separated_by<T, F>(
    out: &mut AnyQuery,
    values: impl IntoIterator<Item = T>,
    mut f: F,
    separator: &str,
) where
    F: FnMut(&mut AnyQuery, T),
{
    let mut len = out.len();
    for v in values {
        if out.len() > len {
            out.push_str(separator);
        }
        len = out.len();
        f(out, v);
    }
}

/// Write, escaping occurrences of `search` char with `replace` while copying into buffer.
#[inline]
pub fn write_escaped(out: &mut AnyQuery, value: &str, search: char, replace: &str) {
    let mut rest = value;
    while let Some((head, tail)) = rest.split_once(search) {
        out.push_str(head);
        out.push_str(replace);
        rest = tail;
    }
    out.push_str(rest);
}

/// Write `value` left padded with zeros to at least `width` digits, without going through `fmt`.
#[inline]
pub fn write_zero_padded(out: &mut AnyQuery, value: u32, width: usize) {
    let mut buffer = itoa::Buffer::new();
    let digits = buffer.format(value);
    let zeros = min(width.saturating_sub(digits.len()), 9);
    if let Some(padding) = "000000000".get(..zeros) {
        out.push_str(padding);
    }
    out.push_str(digits);
}

/// Convenience wrapper converting into a `CString`.
pub fn as_c_string(str: impl AsRef<[u8]>) -> CString {
    unsafe {
        CString::from_vec_with_nul_unchecked(
            str.as_ref()
                .iter()
                .copied()
                .map(|b| if b == 0 { b'?' } else { b })
                .chain(iter::once(0))
                .collect(),
        )
    }
}

#[inline(always)]
pub fn char_ptr_to_string(ptr: *const c_char) -> String {
    if ptr.is_null() {
        String::new()
    } else {
        unsafe { CStr::from_ptr(ptr).to_string_lossy().into_owned() }
    }
}

#[inline(always)]
pub fn error_message_from_ptr<'a>(ptr: &'a *const c_char) -> Cow<'a, str> {
    unsafe {
        if *ptr != ptr::null() {
            CStr::from_ptr(*ptr).to_string_lossy()
        } else {
            Cow::Borrowed("Unknown error (could not extract the message)")
        }
    }
}

/// Consume a prefix of `input` while the predicate returns true, returning that slice.
pub fn consume_while<'s>(input: &mut &'s str, predicate: impl FnMut(&char) -> bool) -> &'s str {
    let len = input
        .chars()
        .take_while(predicate)
        .map(char::len_utf8)
        .sum();
    if len == 0 {
        return "";
    }
    let Some((result, rest)) = input.split_at_checked(len) else {
        return "";
    };
    *input = rest;
    result
}

pub fn extract_number<'s, const SIGNED: bool>(input: &mut &'s str) -> &'s str {
    let mut end = 0;
    let mut chars = input.chars().peekable();
    if SIGNED && matches!(chars.peek(), Some('+') | Some('-')) {
        chars.next();
        end += 1;
    }
    for _ in chars.take_while(char::is_ascii_digit) {
        end += 1;
    }
    let Some((result, rest)) = input.split_at_checked(end) else {
        return "";
    };
    *input = rest;
    result
}

pub fn column_def<'a>(name: &str, table: &'a TableRef) -> Option<&'a ColumnDef> {
    table.columns.iter().find(|v| v.name() == name)
}

#[macro_export]
macro_rules! number_to_month {
    ($month:expr, $throw:expr $(,)?) => {
        match $month {
            1 => ::time::Month::January,
            2 => ::time::Month::February,
            3 => ::time::Month::March,
            4 => ::time::Month::April,
            5 => ::time::Month::May,
            6 => ::time::Month::June,
            7 => ::time::Month::July,
            8 => ::time::Month::August,
            9 => ::time::Month::September,
            10 => ::time::Month::October,
            11 => ::time::Month::November,
            12 => ::time::Month::December,
            _ => $throw,
        }
    };
}

#[macro_export]
macro_rules! month_to_number {
    ($month:expr $(,)?) => {
        match $month {
            ::time::Month::January => 1,
            ::time::Month::February => 2,
            ::time::Month::March => 3,
            ::time::Month::April => 4,
            ::time::Month::May => 5,
            ::time::Month::June => 6,
            ::time::Month::July => 7,
            ::time::Month::August => 8,
            ::time::Month::September => 9,
            ::time::Month::October => 10,
            ::time::Month::November => 11,
            ::time::Month::December => 12,
        }
    };
}

#[macro_export]
/// Conditionally wrap a generated fragment in parentheses.
macro_rules! possibly_parenthesized {
    ($out:ident, $cond:expr, $v:expr) => {
        if $cond {
            $out.push('(');
            $v;
            $out.push(')');
        } else {
            $v;
        }
    };
}

pub const TRUNCATE_LONG_LIMIT: usize = {
    #[cfg(debug_assertions)]
    {
        2000
    }

    #[cfg(not(debug_assertions))]
    {
        497
    }
};

/// Build a `Decimal` from a scaled integer.
#[inline]
pub fn decimal_from_scaled(mut mantissa: i128, mut scale: u32) -> Result<Decimal> {
    if scale <= Decimal::MAX_SCALE
        && let Ok(d) = Decimal::try_from_i128_with_scale(mantissa, scale)
    {
        return Ok(d);
    }
    hint::cold_path();
    while scale > Decimal::MAX_SCALE && mantissa % 10 == 0 {
        mantissa /= 10;
        scale -= 1;
    }
    Decimal::try_from_i128_with_scale(mantissa, scale).map_err(|e| {
        anyhow!("Could not represent a decimal with scale {scale} (mantissa {mantissa}): {e}")
    })
}

/// Largest byte offset `<= limit` that is a valid UTF-8 character boundary in `value`
#[doc(hidden)]
#[inline]
pub const fn truncate_bound(value: &str, limit: usize) -> usize {
    if value.len() <= limit {
        return value.len();
    }
    let mut end = limit;
    while end > 0 && !value.is_char_boundary(end) {
        end -= 1;
    }
    end
}

/// Shortens long strings for logging and error messages.
///
/// Yields at most [`TRUNCATE_LONG_LIMIT`] bytes from the start of the input,
/// followed by `...` when truncation occurred. Multi-byte characters are not split.
pub fn truncate_long(text: &str) -> impl Display + '_ {
    struct Truncated<'a> {
        prefix: &'a str,
        suffix: &'a str,
    }

    impl Display for Truncated<'_> {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.prefix)?;
            f.write_str(self.suffix)
        }
    }

    Truncated {
        prefix: text
            .get(..truncate_bound(text, TRUNCATE_LONG_LIMIT))
            .unwrap_or(text)
            .trim(),
        suffix: if text.len() > TRUNCATE_LONG_LIMIT {
            "...\n"
        } else {
            ""
        },
    }
}

/// Builds a short, log friendly description of a networked connection target:
/// host, port (when specified) and the first path segment (the
/// database/keyspace) when present.
#[inline]
pub fn describe_url<D: Driver>(url: &Url) -> String {
    let mut target = String::with_capacity(32);
    if let Some(host) = url.host_str() {
        let _ = write!(&mut target, "{host}");
    }
    if let Some(port) = url.port() {
        let _ = write!(&mut target, ":{port}");
    }
    if let Some(database) = url
        .path_segments()
        .and_then(|mut v| v.find(|s| !s.is_empty()))
    {
        let _ = write!(&mut target, "/{}", truncate_long(database));
    }
    target
}

/// Builds a short, log-safe description of an embedded connection target:
/// the database path or `:memory:`.
#[inline]
pub fn describe_path(url: &Url) -> String {
    url.query_pairs()
        .any(|(k, v)| k.eq_ignore_ascii_case("mode") && v.eq_ignore_ascii_case("memory"))
        .then(|| ":memory:".into())
        .or_else(|| {
            url.query_pairs()
                .find(|(k, _)| k.eq_ignore_ascii_case("path"))
                .map(|(_, v)| format!("{}", truncate_long(&v)))
        })
        .unwrap_or_else(|| match (url.host_str().unwrap_or_default(), url.path()) {
            ("", "" | "/") => "N/A".into(),
            (host, "") => host.into(),
            (host, path) => format!("{host}{}", truncate_long(path)),
        })
}

/// Incrementally accumulates tokens from a speculative parse stream until one
/// of the supplied parsers succeeds.
///
/// Returns `(accumulated_tokens, (parser1_option, parser2_option, ...))` with
/// exactly one `Some(T)`: the first successful parser.
#[doc(hidden)]
#[macro_export]
macro_rules! take_until {
    ($original:expr, $($parser:expr),+ $(,)?) => {{
        let macro_local_input = $original.fork();
        let mut macro_local_result = (
            TokenStream::new(),
            ($({
                let _ = $parser;
                None
            }),+),
        );
        loop {
            if macro_local_input.is_empty() {
                break;
            }
            let mut parsed = false;
            let produced = ($({
                let attempt = macro_local_input.fork();
                if let Ok(content) = ($parser)(&attempt) {
                    macro_local_input.advance_to(&attempt);
                    parsed = true;
                    Some(content)
                } else {
                    None
                }
            }),+);
            if parsed {
                macro_local_result.1 = produced;
                break;
            }
            macro_local_result.0.append(macro_local_input.parse::<TokenTree>()?);
        }
        $original.advance_to(&macro_local_input);
        macro_local_result
    }};
}

#[macro_export]
/// Implement the `Executor` trait for a transaction wrapper type by
/// delegating each operation to an underlying connection object.
///
/// This reduces boilerplate across driver implementations. The macro expands
/// into an `impl Executor for $transaction<'c>` with forwarding methods for
/// `prepare`, `run`, `fetch`, `execute`, and `append`.
///
/// Parameters:
/// * `$driver`: concrete driver type.
/// * `$transaction`: transaction wrapper type (generic over lifetime `'c`).
/// * `$connection`: field name on the transaction pointing to the connection.
///
/// # Examples
/// ```ignore
/// use crate::{YourDBConnection, YourDBDriver};
/// use tank_core::{Error, Result, Transaction, impl_executor_transaction};
///
/// pub struct YourDBTransaction<'c> {
///     connection: &'c mut YourDBConnection,
/// }
///
/// impl_executor_transaction!(YourDBDriver, YourDBTransaction<'c>, connection);
///
/// impl<'c> Transaction<'c> for YourDBTransaction<'c> { ... }
/// ```
macro_rules! impl_executor_transaction {
    ($driver:ty, $transaction:ident $(< $lt:lifetime >)?, $connection:ident) => {
       impl $(<$lt>)? ::tank_core::Executor for $transaction $(<$lt>)? {
            type Driver = $driver;

            fn driver(&self) -> Self::Driver {
                self.$connection.driver()
            }

            fn accepts_multiple_statements(&self) -> bool {
                self.$connection.accepts_multiple_statements()
            }

            fn batch_size(&self) -> usize {
                self.$connection.batch_size()
            }

            fn do_prepare(
                &mut self,
                sql: &str,
            ) -> impl Future<Output = ::tank_core::Result<<Self::Driver as ::tank_core::Driver>::Prepared>> + Send
            {
                self.$connection.do_prepare(sql)
            }

            fn run<'s>(
                &'s mut self,
                query: impl ::tank_core::AsQuery<Self::Driver> + 's,
            ) -> impl ::tank_core::futures::Stream<
                Item = ::tank_core::Result<::tank_core::QueryResult<impl ::tank_core::Row + 's>>,
            > + Send {
                self.$connection.run(query)
            }

            fn fetch<'s>(
                &'s mut self,
                query: impl ::tank_core::AsQuery<Self::Driver> + 's,
            ) -> impl ::tank_core::futures::Stream<
                Item = ::tank_core::Result<impl ::tank_core::Row + 's>,
            > + Send {
                self.$connection.fetch(query)
            }

            fn execute<'s>(
                &'s mut self,
                query: impl ::tank_core::AsQuery<Self::Driver> + 's,
            ) -> impl Future<Output = ::tank_core::Result<::tank_core::RowsAffected>> + Send {
                self.$connection.execute(query)
            }

            fn append<It>(
                &mut self,
                entities: It,
            ) -> impl Future<Output = ::tank_core::Result<::tank_core::RowsAffected>> + Send
            where
                It: IntoIterator + Send,
                It::IntoIter: Send,
                It::Item: ::tank_core::AsEntity,
            {
                self.$connection.append(entities)
            }
        }
    }
}
