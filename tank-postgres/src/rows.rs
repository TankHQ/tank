use crate::util::extract_value;
use futures::stream::Stream;
use postgres_types::{FromSql, Type};
use std::{
    borrow::Cow,
    cmp::min,
    error::Error,
    fmt::{self, Debug, Formatter},
    future::Future,
    mem,
    pin::Pin,
    str,
    task::{Context, Poll},
};
use tank_core::{Error as TankError, Result, Row, RowLabels, Value};
use tokio_postgres::RowStream;

/// Stream adapter that awaits the query execution future once, then yields rows from `PostgresRows`.
pub(crate) struct PostgresStream<'s, F> {
    fut: Option<F>,
    rows: Option<PostgresRows<'s>>,
}

impl<'s, F> PostgresStream<'s, F> {
    #[inline(always)]
    pub(crate) const fn new(fut: F) -> Self {
        Self {
            fut: Some(fut),
            rows: None,
        }
    }

    #[cold]
    #[inline(never)]
    fn poll_init(&mut self, cx: &mut Context<'_>) -> Poll<Result<()>>
    where
        F: Future<Output = Result<PostgresRows<'s>>>,
    {
        let Some(fut) = self.fut.as_mut() else {
            return Poll::Ready(Ok(()));
        };
        let Poll::Ready(res) = unsafe { Pin::new_unchecked(fut) }.poll(cx) else {
            return Poll::Pending;
        };
        self.fut = None;
        self.rows = Some(res?);
        Poll::Ready(Ok(()))
    }
}

impl<'s, F> Stream for PostgresStream<'s, F>
where
    F: Future<Output = Result<PostgresRows<'s>>>,
{
    type Item = Result<PostgresRow<'s>>;

    #[inline(always)]
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = unsafe { self.get_unchecked_mut() };
        if let Some(rows) = this.rows.as_mut() {
            return rows.poll_next(cx);
        }
        match this.poll_init(cx) {
            Poll::Ready(Ok(())) => match this.rows.as_mut() {
                Some(rows) => rows.poll_next(cx),
                None => Poll::Ready(None),
            },
            Poll::Ready(Err(e)) => Poll::Ready(Some(Err(e))),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A streaming view over a `tokio_postgres::RowStream` and shared column labels.
pub struct PostgresRows<'s> {
    first: Option<tokio_postgres::Row>,
    stream: RowStream,
    labels: &'s RowLabels,
    /// Set when the underlying `RowStream` has already been fully drained
    /// (zero-row raw query pre-polled in `fetch_inner`): polling a completed
    /// `tokio_postgres::RowStream` yields `Error::closed()`.
    done: bool,
}

impl<'s> PostgresRows<'s> {
    #[inline(always)]
    pub(crate) const fn new(
        first: Option<tokio_postgres::Row>,
        stream: RowStream,
        labels: &'s RowLabels,
    ) -> Self {
        Self {
            first,
            stream,
            labels,
            done: false,
        }
    }

    #[inline(always)]
    pub(crate) const fn new_drained(stream: RowStream, labels: &'s RowLabels) -> Self {
        Self {
            first: None,
            stream,
            labels,
            done: true,
        }
    }

    #[inline(always)]
    fn poll_next(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<PostgresRow<'s>>>> {
        if self.done {
            return Poll::Ready(None);
        }
        if let Some(row) = self.first.take() {
            return Poll::Ready(Some(Ok(PostgresRow {
                row,
                labels: self.labels,
            })));
        }
        match unsafe { Pin::new_unchecked(&mut self.stream) }.poll_next(cx) {
            Poll::Ready(Some(Ok(row))) => Poll::Ready(Some(Ok(PostgresRow {
                row,
                labels: self.labels,
            }))),
            Poll::Ready(Some(Err(e))) => {
                let error = row_error(e);
                #[cold]
                #[inline(never)]
                fn row_error(e: tokio_postgres::Error) -> TankError {
                    let error = TankError::new(e);
                    log::error!("{error:#}");
                    error
                }
                Poll::Ready(Some(Err(error)))
            }
            Poll::Ready(None) => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        }
    }
}

/// A native row view borrowing the connection's cached column labels.
pub struct PostgresRow<'a> {
    pub(crate) row: tokio_postgres::Row,
    pub(crate) labels: &'a RowLabels,
}

impl Row for PostgresRow<'_> {
    #[inline(always)]
    fn labels(&self) -> &[String] {
        self.labels
    }

    #[inline(always)]
    fn len(&self) -> usize {
        min(self.labels.len(), self.row.len())
    }

    #[inline(always)]
    fn value(&self, index: usize) -> Option<Cow<'_, Value<'_>>> {
        if index >= self.len() {
            return None;
        }
        let raw = match self.row.try_get::<usize, RawCell<'_>>(index) {
            Ok(RawCell(Some(raw))) => raw,
            Ok(RawCell(None)) => return Some(Cow::Owned(Value::Null)),
            Err(e) => {
                mem::forget(e);
                return None;
            }
        };
        let column = self.row.columns().get(index)?;
        // `BOOL` also places a 1-byte `Option<bool>` store at offset 1..2 of `Value`,
        // splitting the 3-byte 1..4 gap into `i8` + `i16` so LLVM SROA promotes both to SSA.
        match *column.type_() {
            Type::BOOL => match *raw {
                [b] => Some(Cow::Owned(Value::Boolean(Some(b != 0)))),
                _ => Some(Cow::Owned(Value::Null)),
            },
            Type::INT4 => match raw.try_into() {
                Ok(b) => Some(Cow::Owned(Value::Int32(Some(i32::from_be_bytes(b))))),
                Err(_) => Some(Cow::Owned(Value::Null)),
            },
            Type::VARCHAR | Type::TEXT => match str::from_utf8(raw) {
                Ok(text) => Some(Cow::Owned(Value::Varchar(Some(Cow::Borrowed(text))))),
                Err(_) => Some(Cow::Owned(Value::Null)),
            },
            ref ty => {
                let res = decode_fallback(ty, raw);
                #[inline(never)]
                fn decode_fallback<'a>(ty: &Type, raw: &'a [u8]) -> Option<Value<'a>> {
                    extract_value(ty, Some(raw)).ok()
                }
                match res {
                    Some(v) => Some(Cow::Owned(v)),
                    None => Some(Cow::Owned(Value::Null)),
                }
            }
        }
    }
}

impl Debug for PostgresRow<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("PostgresRow")
            .field("labels", &self.labels)
            .field("len", &self.len())
            .finish()
    }
}

struct RawCell<'a>(Option<&'a [u8]>);

impl<'a> FromSql<'a> for RawCell<'a> {
    #[inline(always)]
    fn from_sql(
        _t: &Type,
        raw: &'a [u8],
    ) -> std::result::Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Self(Some(raw)))
    }

    #[inline(always)]
    fn from_sql_null(_t: &Type) -> std::result::Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Self(None))
    }

    #[inline(always)]
    fn from_sql_nullable(
        _t: &Type,
        raw: Option<&'a [u8]>,
    ) -> std::result::Result<Self, Box<dyn Error + Sync + Send>> {
        Ok(Self(raw))
    }

    #[inline(always)]
    fn accepts(_t: &Type) -> bool {
        true
    }
}
