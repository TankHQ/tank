use anyhow::anyhow;
use std::{
    any::Any,
    fmt::{self, Display},
    mem,
};
use tank_core::{AsValue, Prepared, Result, ValueOwned};

/// ClickHouse prepared statement.
///
/// ClickHouse has no wire-level query parameter binding.
/// The equivalent is typed query parameters (`{name:Type}`) fed through `SET param_name = ...`.
/// The writer emits provisional `{pN:Nullable(String)}` markers and records their offsets.
/// [`ClickHouseSqlWriter::build_parameterized_sql`] rewrites them into the final query.
#[derive(Debug)]
pub struct ClickHousePrepared {
    pub(crate) sql: String,
    pub(crate) markers: Vec<QueryParam>,
    pub(crate) params: Vec<ValueOwned>,
    pub(crate) index: u64,
}

impl ClickHousePrepared {
    /// Create a prepared statement for the given SQL, scanning the
    /// `{pN:Nullable(String)}` markers emitted by `write_question_mark`.
    pub fn new(sql: String) -> Self {
        Self {
            markers: Self::scan_markers(&sql),
            sql,
            params: Vec::new(),
            index: 0,
        }
    }

    /// Finds the byte spans of every provisional `{pN:Nullable(String)}` marker.
    fn scan_markers(sql: &str) -> Vec<QueryParam> {
        let needle_suffix: &str = ":Nullable(String)}";
        let mut markers = Vec::new();
        let mut cursor = 0;
        while let Some(found) = sql.get(cursor..).and_then(|rest| rest.find("{p")) {
            let begin = cursor + found;
            let Some(end) = sql.get(begin..).and_then(|rest| rest.find(needle_suffix)) else {
                break;
            };
            let Some(digits) = sql.get(begin + 2..begin + end) else {
                break;
            };
            if !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit()) {
                markers.push(QueryParam {
                    begin,
                    end: begin + end + needle_suffix.len(),
                });
            }
            cursor = begin + end + needle_suffix.len();
        }
        markers
    }

    /// The raw SQL with provisional parameter markers.
    pub fn sql(&self) -> &str {
        &self.sql
    }

    /// The byte spans of the provisional parameter markers.
    pub fn markers(&self) -> &[QueryParam] {
        &self.markers
    }

    /// The currently bound values.
    pub fn params(&self) -> &[ValueOwned] {
        &self.params
    }

    /// Take the bound parameters, resetting the bind index.
    pub fn take_params(&mut self) -> Vec<ValueOwned> {
        self.index = 0;
        mem::take(&mut self.params)
    }
}

impl Prepared for ClickHousePrepared {
    fn is_empty(&self) -> bool {
        false
    }

    fn as_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    fn clear_bindings(&mut self) -> Result<&mut Self> {
        self.params.clear();
        self.index = 0;
        Ok(self)
    }

    fn bind(&mut self, value: impl AsValue) -> Result<&mut Self> {
        self.bind_index(value, self.index)
    }

    fn bind_index(&mut self, value: impl AsValue, index: u64) -> Result<&mut Self> {
        let count = self.markers.len();
        if self.params.is_empty() {
            self.params.resize_with(count, Default::default);
        }
        let target = usize::try_from(index)
            .ok()
            .and_then(|i| self.params.get_mut(i))
            .ok_or_else(|| {
                let error =
                    anyhow!("Index {index} cannot be bound, the query has only {count} parameters");
                log::error!("{error:#}");
                error
            })?;
        *target = value.as_value().into_owned();
        self.index = index.saturating_add(1);
        Ok(self)
    }
}

impl Display for ClickHousePrepared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "ClickHousePrepared: {}", self.sql)
    }
}

/// Byte span of a provisional parameter marker inside the prepared SQL.
#[derive(Clone, Copy, Debug)]
pub struct QueryParam {
    pub begin: usize,
    pub end: usize, // exclusive
}
