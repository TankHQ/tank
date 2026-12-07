use crate::{ValueWrap, util::postgres_type_to_value};
use anyhow::anyhow;
use std::{
    any::Any,
    borrow::Cow,
    fmt::{self, Debug, Display},
    mem,
};
use tank_core::{AsValue, CollectionType, Prepared, Result, RowLabels, Value, ValueOwned};
use tokio_postgres::Statement;

/// Postgres prepared statement.
#[derive(Debug)]
pub struct PostgresPrepared {
    pub(crate) statement: Statement,
    pub(crate) labels: RowLabels,
    pub(crate) params: Vec<ValueOwned>,
    pub(crate) index: u64,
}

impl PostgresPrepared {
    pub(crate) fn new(statement: Statement) -> Self {
        let labels = statement
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        Self {
            statement,
            labels,
            params: Vec::new(),
            index: 0,
        }
    }

    #[inline]
    pub(crate) fn take_params(&mut self) -> Result<Vec<ValueWrap<'static>>> {
        self.index = 0;
        if self.params.is_empty() {
            return Ok(Vec::new());
        }
        let types = self.statement.params();
        mem::take(&mut self.params)
            .into_iter()
            .enumerate()
            .map(|(i, param)| {
                let Some(t) = types.get(i) else {
                    return Err(anyhow!(
                        "Parameter {i} has no corresponding PostgreSQL type"
                    ));
                };
                let mut target = postgres_type_to_value(t);
                if matches!(target, Value::List(..)) {
                    // Postgres array OIDs do not encode dimensionality, so match the bound value's depth.
                    let mut inner = &param;
                    while let Value::Array(_, collection) | Value::List(_, collection) = inner {
                        inner = &collection.element;
                        if matches!(inner, Value::Array(..) | Value::List(..)) {
                            target = Value::List(
                                None,
                                Box::new(CollectionType {
                                    element: target,
                                    len: 0,
                                }),
                            );
                        }
                    }
                }
                Ok(ValueWrap(Cow::Owned(param.try_as(&target)?)))
            })
            .collect()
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
        let len = self.statement.params().len();
        self.params.resize_with(len, Default::default);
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

impl Display for PostgresPrepared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("PostgresPrepared: ")?;
        self.statement.fmt(f)
    }
}
