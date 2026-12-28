use crate::TankParam;
use anyhow::anyhow;
use std::{
    any::Any,
    fmt::{self, Debug, Display},
};
use tank_core::{AsValue, Prepared, Result, ValueOwned};

/// Postgres prepared statement.
#[derive(Debug)]
pub struct PostgresPrepared {
    pub(crate) sql: String,
    pub(crate) params: Vec<ValueOwned>,
    pub(crate) encoded_params: Vec<TankParam>,
    pub(crate) index: u64,
}

impl PostgresPrepared {
    pub(crate) fn new(sql: String) -> Self {
        Self {
            sql,
            params: Vec::new(),
            encoded_params: Vec::new(),
            index: 0,
        }
    }

    /// Encodes the bound values into wtx parameters.
    #[inline]
    pub(crate) fn encode_params(&mut self) -> Result<()> {
        self.index = 0;
        if self.params.is_empty() {
            self.encoded_params.clear();
            return Ok(());
        }
        let result = TankParam::encode_all(&self.params, &mut self.encoded_params);
        self.params.clear();
        result
    }
}

impl Prepared for PostgresPrepared {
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
        let idx = usize::try_from(index).map_err(|_| {
            anyhow!(
                "Index {index} cannot be bound, only {} parameters are currently bound",
                self.params.len(),
            )
        })?;
        if idx > self.params.len() {
            return Err(anyhow!(
                "Index {index} cannot be bound, only {} parameters are currently bound",
                self.params.len(),
            ));
        }
        if let Some(slot) = self.params.get_mut(idx) {
            *slot = value.as_value().into_owned();
        } else {
            self.params.push(value.as_value().into_owned());
        }
        self.index = index.saturating_add(1);
        Ok(self)
    }
}

impl Display for PostgresPrepared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PostgresPrepared: {}", self.sql)
    }
}
