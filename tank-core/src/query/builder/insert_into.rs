use crate::{
    AnyQuery, AsEntity, BoxQueryBuilder, ColumnDef, Dataset, Driver, Entity, Expression,
    ExpressionCollection, NA, Query, SelectQuery, SelectQueryBuilder, SqlWriter, TableRef, Value,
};
use futures::future::Either;
use std::{borrow::Cow, iter, marker::PhantomData};

/// `INSERT INTO table (columns) VALUES (values), ... [ON CONFLICT (primary key) DO UPDATE SET ...]`
///
/// Start with `Sql().insert_into(table)`.
pub trait InsertIntoQuery {
    /// Dataset of the SELECT producing the rows, unused for rows of values.
    type From: Dataset;

    /// Get the table the rows are inserted into.
    fn get_table(&self) -> &TableRef;

    /// Get the columns, empty for all the table columns in order.
    fn get_columns(&self) -> &[ColumnDef];

    /// Get rows of expression cells, or the SELECT producing the inserted rows.
    fn get_values(
        &self,
    ) -> Either<
        impl Iterator<Item = impl Iterator<Item = impl Expression>>,
        &impl SelectQuery<Self::From>,
    >;

    /// Whether existing rows are updated on a primary key conflict.
    fn get_update(&self) -> bool;
}

impl<T: InsertIntoQuery> InsertIntoQuery for &T {
    type From = T::From;

    fn get_table(&self) -> &TableRef {
        (**self).get_table()
    }

    fn get_columns(&self) -> &[ColumnDef] {
        (**self).get_columns()
    }

    fn get_values(
        &self,
    ) -> Either<
        impl Iterator<Item = impl Iterator<Item = impl Expression>>,
        &impl SelectQuery<Self::From>,
    > {
        (**self).get_values()
    }

    fn get_update(&self) -> bool {
        (**self).get_update()
    }
}

/// Typed builder for `INSERT INTO` statements (entities, explicit value/expression rows, upserts, and `INSERT ... SELECT`).
///
/// Start with [`Sql::insert_into`](crate::Sql::insert_into).
pub struct InsertIntoQueryBuilder<Values, Update> {
    pub(crate) table: TableRef,
    pub(crate) columns: Cow<'static, [ColumnDef]>,
    pub(crate) values: Values,
    pub(crate) update: bool,
    pub(crate) _update: PhantomData<Update>,
}

impl<V, U> InsertIntoQueryBuilder<V, U> {
    fn with<Values, Update>(
        self,
        values: Values,
        update: bool,
    ) -> InsertIntoQueryBuilder<Values, Update> {
        InsertIntoQueryBuilder {
            table: self.table,
            columns: self.columns,
            values,
            update,
            _update: PhantomData,
        }
    }
}

impl<V, U> InsertIntoQueryBuilder<V, U>
where
    Self: InsertIntoQuery,
{
    /// Builds the query for `driver`.
    pub fn build<D: Driver>(&self, driver: &D) -> Query<D> {
        let mut query = AnyQuery::default();
        self.write_into(&driver.sql_writer(), &mut query);
        query.into()
    }

    /// Writes the statement into an existing query.
    pub fn write_into(&self, writer: &impl SqlWriter, out: &mut AnyQuery) {
        writer.write_insert(out, self);
    }

    /// Erases the builder into a [`BoxQueryBuilder`], to store it and run it later on any executor.
    pub fn boxed(self) -> BoxQueryBuilder
    where
        Self: 'static,
    {
        BoxQueryBuilder::new(move |writer, out| self.write_into(writer, out))
    }
}

impl<R> InsertIntoQueryBuilder<R, NA>
where
    Self: InsertIntoQuery,
{
    /// Update the existing rows on a conflict on the table primary key (upsert).
    pub fn update(self) -> InsertIntoQueryBuilder<R, bool> {
        InsertIntoQueryBuilder {
            table: self.table,
            columns: self.columns,
            values: self.values,
            update: true,
            _update: PhantomData,
        }
    }
}

impl InsertIntoQueryBuilder<(), NA> {
    /// Insert rows of expressions following the columns order.
    ///
    /// Eg: `.values([expr!(?, ?), expr!(?, ?)])` or `.values([[1.as_value(), "a".as_value()]])`.
    pub fn values<Rows>(self, rows: Rows) -> InsertIntoQueryBuilder<Rows::IntoIter, NA>
    where
        Rows: IntoIterator,
        Rows::IntoIter: Clone,
        Rows::Item: IntoIterator,
        <Rows::Item as IntoIterator>::Item: Expression,
    {
        self.with(rows.into_iter(), false)
    }

    /// Insert the rows of a SELECT, continued like any SELECT, into the columns.
    ///
    /// Eg: `.select(User::columns())`, `.select([User::id, User::name])` or `.select(expr!(User::id, LOWER(User::name)))`.
    pub fn select<S: ExpressionCollection>(self, select: S) -> InsertSelectQueryBuilder<S> {
        SelectQueryBuilder {
            select,
            from: None,
            where_expr: None,
            group_by: None,
            having: None,
            order_by: None,
            limit: None,
            offset: None,
            distinct: false,
            _state: PhantomData,
            insert: self.with(NA, false),
        }
    }
}

impl InsertIntoQueryBuilder<NA, NA> {
    /// Insert entities, taking the columns and values from `AsEntity` (borrowed slices, owned arrays, filtered or mapped iterators).
    ///
    /// Eg: `.values(&entities)`, `.values([&a, &b])`, or `.values(items.iter().filter(|x| x.active))`.
    pub fn values<'a, Entities>(
        mut self,
        entities: Entities,
    ) -> InsertIntoQueryBuilder<impl Iterator<Item = impl Iterator<Item = Value<'a>>> + Clone, NA>
    where
        Entities: IntoIterator,
        Entities::Item: AsEntity + 'a,
        Entities::IntoIter: Clone,
    {
        type E<It> = <<It as IntoIterator>::Item as AsEntity>::Entity;
        // A table named by hand takes the columns and primary key of the entities.
        if self.table.columns.is_empty() {
            self.table.columns = E::<Entities>::columns().into();
            self.table.primary_key = E::<Entities>::table().primary_key.clone();
        }
        self.columns = Cow::Borrowed(E::<Entities>::columns());
        self.with(entities.into_iter().map(AsEntity::into_values), false)
    }

    /// Name the columns of the values or of the SELECT that follow.
    ///
    /// Eg: `.columns([User::id, User::name])`, `.columns(User::columns())`, or `.columns(["id", "name"])`.
    pub fn columns<Col: Into<ColumnDef>>(
        mut self,
        columns: impl IntoIterator<Item = Col>,
    ) -> InsertIntoQueryBuilder<(), NA> {
        self.columns = Cow::Owned(columns.into_iter().map(Into::into).collect());
        self.with((), false)
    }

    /// Insert the rows of a SELECT, continued like any SELECT, matched to the table columns by position.
    ///
    /// Eg: `.select(User::columns())`, `.select([User::id, User::name])` or `.select(expr!(User::id, LOWER(User::name)))`.
    pub fn select<S: ExpressionCollection>(self, select: S) -> InsertSelectQueryBuilder<S> {
        self.with((), false).select(select)
    }
}

impl<R, U> InsertIntoQuery for InsertIntoQueryBuilder<R, U>
where
    R: IntoIterator + Clone,
    R::Item: IntoIterator,
    <R::Item as IntoIterator>::Item: Expression,
{
    type From = NA;

    fn get_table(&self) -> &TableRef {
        &self.table
    }

    fn get_columns(&self) -> &[ColumnDef] {
        &self.columns
    }

    fn get_values(
        &self,
    ) -> Either<
        impl Iterator<Item = impl Iterator<Item = impl Expression>>,
        &impl SelectQuery<Self::From>,
    > {
        type NoSelect = SelectQueryBuilder<NA>;
        Either::<_, &NoSelect>::Left(self.values.clone().into_iter().map(IntoIterator::into_iter))
    }

    fn get_update(&self) -> bool {
        self.update
    }
}

/// Typed builder for `INSERT INTO ... SELECT ...`, continuing with all [`SelectQueryBuilder`] clauses.
///
/// Start with `.select(columns)` on [`InsertIntoQueryBuilder`].
pub type InsertSelectQueryBuilder<
    S,
    D = NA,
    F = NA,
    W = NA,
    G = NA,
    H = NA,
    O = NA,
    L = NA,
    Off = NA,
> = SelectQueryBuilder<S, D, F, W, G, H, O, L, Off, InsertIntoQueryBuilder<NA, NA>>;

impl<S, D, F, W, G, H, O, L, Off> InsertSelectQueryBuilder<S, D, F, W, G, H, O, L, Off>
where
    S: ExpressionCollection,
    F: Dataset,
    W: Expression,
    G: ExpressionCollection,
    H: Expression,
    O: ExpressionCollection,
{
    /// Builds the query for `driver`.
    pub fn build<Drv: Driver>(&self, driver: &Drv) -> Query<Drv> {
        let mut query = AnyQuery::default();
        self.write_into(&driver.sql_writer(), &mut query);
        query.into()
    }

    /// Writes the statement into an existing query.
    pub fn write_into(&self, writer: &impl SqlWriter, out: &mut AnyQuery) {
        writer.write_insert(out, self);
    }

    /// Erases the builder into a [`BoxQueryBuilder`], to store it and run it later on any executor.
    pub fn boxed(self) -> BoxQueryBuilder
    where
        Self: 'static,
    {
        BoxQueryBuilder::new(move |writer, out| self.write_into(writer, out))
    }
}

impl<S, D, F, W, G, H, O, L, Off> InsertIntoQuery
    for InsertSelectQueryBuilder<S, D, F, W, G, H, O, L, Off>
where
    S: ExpressionCollection,
    F: Dataset,
    W: Expression,
    G: ExpressionCollection,
    H: Expression,
    O: ExpressionCollection,
{
    type From = F;

    fn get_table(&self) -> &TableRef {
        &self.insert.table
    }

    fn get_columns(&self) -> &[ColumnDef] {
        &self.insert.columns
    }

    fn get_values(
        &self,
    ) -> Either<
        impl Iterator<Item = impl Iterator<Item = impl Expression>>,
        &impl SelectQuery<Self::From>,
    > {
        Either::<iter::Empty<iter::Empty<NA>>, _>::Right(self)
    }

    fn get_update(&self) -> bool {
        false
    }
}
