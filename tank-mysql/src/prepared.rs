use crate::ValueWrap;
use anyhow::anyhow;
use mysql_async::{Params, Statement};
use std::{
    any::Any,
    borrow::Cow,
    fmt::{self, Debug, Display},
    mem,
};
use tank_core::{AsValue, Prepared, Result, ValueOwned};

#[derive(Debug)]
/// Prepared statement wrapper for MySQL/MariaDB.
///
/// Stores the underlying `mysql_async::Statement`, accumulated parameter `Value`s and the next bind index.
/// Implements `Prepared` for use by the `Executor` implementations.
pub struct MySQLPrepared {
    pub(crate) statement: Statement,
    pub(crate) params: Vec<ValueOwned>,
    pub(crate) index: u64,
}

impl MySQLPrepared {
    #[inline(always)]
    pub(crate) const fn new(statement: Statement) -> Self {
        Self {
            statement,
            params: Vec::new(),
            index: 0,
        }
    }

    #[inline]
    pub(crate) fn take_params(&mut self) -> Result<Params> {
        self.index = 0;
        Ok(Params::Positional(
            mem::take(&mut self.params)
                .into_iter()
                .map(|v| ValueWrap(Cow::Owned(v)).try_into())
                .collect::<Result<_>>()?,
        ))
    }
}

impl Prepared for MySQLPrepared {
    #[inline(always)]
    fn as_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }

    #[inline(always)]
    fn is_empty(&self) -> bool {
        false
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
        let len = self.statement.num_params();
        if self.params.is_empty() {
            self.params.resize_with(len as _, Default::default);
        }
        let target = usize::try_from(index)
            .ok()
            .and_then(|i| self.params.get_mut(i))
            .ok_or_else(|| {
                anyhow!("Index {index} cannot be bound, the query has only {len} parameters")
            })?;
        *target = value.as_value().into_owned();
        self.index = index.saturating_add(1);
        Ok(self)
    }
}

impl Display for MySQLPrepared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MySQLPrepared: ")?;
        self.statement.fmt(f)
    }
}

pub type MariaDBPrepared = MySQLPrepared;
