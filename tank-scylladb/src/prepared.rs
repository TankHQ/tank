use crate::ValueWrap;
use anyhow::anyhow;
use scylla::statement::prepared::PreparedStatement;
use std::{
    any::Any,
    fmt::{self, Debug, Display, Formatter},
    mem,
};
use tank_core::{AsValue, Prepared, Result};

/// Prepared statement wrapper for ScyllaDB.
///
/// Contains the `PreparedStatement`, accumulated params and current bind index used when converting `tank_core::Value` into driver parameters.
pub struct ScyllaDBPrepared {
    pub(crate) statement: PreparedStatement,
    pub(crate) params: Vec<ValueWrap>,
    pub(crate) index: u64,
}

impl ScyllaDBPrepared {
    #[inline(always)]
    pub(crate) const fn new(statement: PreparedStatement) -> Self {
        Self {
            statement,
            params: Vec::new(),
            index: 0,
        }
    }

    #[inline]
    pub(crate) fn take_params(&mut self) -> Result<Vec<ValueWrap>> {
        self.index = 0;
        Ok(mem::take(&mut self.params))
    }
}

impl Prepared for ScyllaDBPrepared {
    #[inline(always)]
    fn as_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    #[inline(always)]
    fn is_empty(&self) -> bool {
        self.statement.get_statement().is_empty()
    }

    #[inline(always)]
    fn clear_bindings(&mut self) -> Result<&mut Self> {
        self.params.clear();
        self.index = 0;
        Ok(self)
    }

    #[inline(always)]
    fn bind(&mut self, value: impl AsValue) -> Result<&mut Self> {
        self.bind_index(value, self.index)
    }

    fn bind_index(&mut self, value: impl AsValue, index: u64) -> Result<&mut Self> {
        let len = self.statement.get_variable_col_specs().len();
        if self.params.is_empty() {
            self.params.resize_with(len, Default::default);
        }
        let target = usize::try_from(index)
            .ok()
            .and_then(|i| self.params.get_mut(i))
            .ok_or_else(|| {
                anyhow!("Index {index} cannot be bound, the query has only {len} parameters")
            })?;
        *target = value.as_value().into_owned().into();
        self.index = index.saturating_add(1);
        Ok(self)
    }
}

impl Debug for ScyllaDBPrepared {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScyllaDBPrepared")
            .field("index", &self.index)
            .finish()
    }
}

impl Display for ScyllaDBPrepared {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("ScyllaDBPrepared")
    }
}
