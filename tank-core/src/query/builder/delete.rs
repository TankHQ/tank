use crate::{AnyQuery, BoxQueryBuilder, Dataset, Driver, Expression, Query, SqlWriter};

/// `DELETE FROM table WHERE condition`
///
/// Start with `Sql().delete_from(dataset)`.
pub trait DeleteQuery<From: Dataset> {
    /// Get the dataset rows are deleted from.
    fn get_from(&self) -> &From;

    /// Get WHERE clause expression.
    fn get_where(&self) -> &Option<impl Expression>;
}

impl<'t, From, T> DeleteQuery<From> for &'t T
where
    From: Dataset + 't,
    T: DeleteQuery<From>,
{
    fn get_from(&self) -> &From {
        (*self).get_from()
    }

    fn get_where(&self) -> &Option<impl Expression> {
        (*self).get_where()
    }
}

/// Typed builder for `DELETE FROM` statements, enforcing `.where_expr(..)` before finalizing.
///
/// Start with [`Sql::delete_from`](crate::Sql::delete_from).
pub struct DeleteQueryBuilder<From, Where = ()> {
    pub(crate) from: From,
    pub(crate) where_expr: Option<Where>,
}

impl<F, W> DeleteQueryBuilder<F, W> {
    /// Returns the target dataset.
    pub const fn get_from(&self) -> &F {
        &self.from
    }

    /// Returns the WHERE condition expression, if set.
    pub const fn get_where(&self) -> &Option<W> {
        &self.where_expr
    }
}

impl<F, W> DeleteQueryBuilder<F, W>
where
    F: Dataset,
    W: Expression,
{
    /// Builds the query for `driver`.
    pub fn build<D: Driver>(&self, driver: &D) -> Query<D> {
        let mut query = AnyQuery::default();
        self.write_into(&driver.sql_writer(), &mut query);
        query.into()
    }

    /// Writes the statement into an existing query.
    pub fn write_into(&self, writer: &impl SqlWriter, out: &mut AnyQuery) {
        writer.write_delete(out, self);
    }

    /// Erases the builder into a [`BoxQueryBuilder`], to store it and run it later on any executor.
    pub fn boxed(self) -> BoxQueryBuilder
    where
        Self: 'static,
    {
        BoxQueryBuilder::new(move |writer, out| self.write_into(writer, out))
    }
}

impl<F: Dataset> DeleteQueryBuilder<F, ()> {
    /// Sets the `WHERE` condition. Required before finalizing: pass `true` to delete every row.
    ///
    /// Eg: `.where_expr(expr!(User::active == false))` or `.where_expr(entity.primary_key_expr())`.
    pub fn where_expr<Where: Expression>(self, condition: Where) -> DeleteQueryBuilder<F, Where> {
        DeleteQueryBuilder {
            from: self.from,
            where_expr: Some(condition),
        }
    }
}

impl<F, W> DeleteQuery<F> for DeleteQueryBuilder<F, W>
where
    F: Dataset,
    W: Expression,
{
    fn get_from(&self) -> &F {
        self.get_from()
    }

    fn get_where(&self) -> &Option<impl Expression> {
        self.get_where()
    }
}
