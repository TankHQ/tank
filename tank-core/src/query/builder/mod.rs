mod create_schema;
mod create_table;
mod delete;
mod drop_schema;
mod drop_table;
mod dyn_writer;
mod insert_into;
mod select;
mod update;
mod view;

use crate::{
    AnyQuery, ColumnDef, ColumnRef, Context, Dataset, Driver, Expression, ExpressionVisitor,
    OpPrecedence, Query, SqlWriter, TableRef,
};
use std::{borrow::Cow, iter, marker::PhantomData};

pub use create_schema::*;
pub use create_table::*;
pub use delete::*;
pub use drop_schema::*;
pub use drop_table::*;
pub(crate) use dyn_writer::*;
pub use insert_into::*;
pub use select::*;
pub use update::*;

/// Entry point of the query builders, as in `Sql().select(columns).from(table)`.
#[derive(Default, Debug)]
pub struct Sql();

impl Sql {
    /// Create a SELECT query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().select(User::columns())`, `Sql().select([User::id, User::name])`,
    /// `Sql().select(User::name)` or `Sql().select(cols!(User::city, COUNT(*) as population), MAX(User::rank), ..)`.
    pub fn select<Select: ExpressionCollection>(
        self,
        select: Select,
    ) -> SelectQueryBuilder<Select> {
        SelectQueryBuilder {
            select,
            from: Default::default(),
            where_expr: Default::default(),
            group_by: Default::default(),
            having: Default::default(),
            order_by: Default::default(),
            limit: Default::default(),
            offset: Default::default(),
            distinct: Default::default(),
            _state: PhantomData,
            insert: NA,
        }
    }

    /// Create a INSERT INTO query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().insert_into("table")`, `Sql().insert_into(("schema", "table"))` or `Sql().insert_into(Entity::table())`.
    pub fn insert_into(self, table: impl Into<TableRef>) -> InsertIntoQueryBuilder<NA, NA> {
        InsertIntoQueryBuilder {
            table: table.into(),
            columns: Cow::Borrowed(&[]),
            values: NA,
            update: false,
            _update: Default::default(),
        }
    }

    /// Create a UPDATE query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().update(MyEntity::table())`, `Sql().update(("schema", "table"))`,
    ///
    /// `Sql().update(join!(Book JOIN Author ON Book::author == Author::id))`.
    pub fn update<From: Dataset>(self, from: From) -> UpdateQueryBuilder<From> {
        UpdateQueryBuilder {
            from,
            set: (),
            where_expr: None,
        }
    }

    /// Create a DELETE FROM query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().delete_from(MyEntity::table())`, `Sql().delete_from(("schema", "table"))`.
    pub fn delete_from<From: Dataset>(self, from: From) -> DeleteQueryBuilder<From> {
        DeleteQueryBuilder {
            from,
            where_expr: None,
        }
    }

    /// Create a CREATE TABLE query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().create_table(MyEntity::table())`, `Sql().create_table(("schema", "table"))` or `Sql().create_table("table")`.
    pub fn create_table(self, table: impl Into<TableRef>) -> CreateTableQueryBuilder {
        CreateTableQueryBuilder {
            table: table.into(),
            if_not_exists: Default::default(),
            _state: PhantomData,
        }
    }

    /// Create a DROP TABLE query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().drop_table(MyEntity::table())`, `Sql().drop_table(("schema", "table"))` or `Sql().drop_table("table")`.
    pub fn drop_table(self, table: impl Into<TableRef>) -> DropTableQueryBuilder<NA> {
        DropTableQueryBuilder {
            table: table.into(),
            if_exists: Default::default(),
            _e: Default::default(),
        }
    }

    /// Create a CREATE SCHEMA query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().create_schema("operations")`.
    pub fn create_schema(
        self,
        schema: impl Into<Cow<'static, str>>,
    ) -> CreateSchemaQueryBuilder<NA> {
        CreateSchemaQueryBuilder {
            table: TableRef {
                schema: schema.into(),
                ..Default::default()
            },
            if_not_exists: false,
            _e: PhantomData,
        }
    }

    /// Create a DROP SCHEMA query builder. Finalize it by calling either: `.build(&driver)`, `.write_into(&driver.sql_writer(), &mut out)` or `.boxed()`.
    ///
    /// Eg: `Sql().drop_schema("operations")`.
    pub fn drop_schema(self, schema: impl Into<Cow<'static, str>>) -> DropSchemaQueryBuilder<NA> {
        DropSchemaQueryBuilder {
            table: TableRef {
                schema: schema.into(),
                ..Default::default()
            },
            if_exists: false,
            _e: PhantomData,
        }
    }
}

/// A builder of any statement kind, erased by calling `.boxed()` before the driver is known.
///
/// Store it, then run it on any executor with `execute(&query)`: the executor's driver renders it.
pub struct BoxQueryBuilder(Box<dyn Fn(&AnyWriter, &mut AnyQuery)>);

impl BoxQueryBuilder {
    pub(crate) fn new(write: impl Fn(&AnyWriter, &mut AnyQuery) + 'static) -> Self {
        Self(Box::new(write))
    }

    /// Builds the query for `driver`.
    pub fn build<D: Driver + 'static>(&self, driver: &D) -> Query<D> {
        let mut query = AnyQuery::default();
        self.build_into(driver, &mut query);
        query.into()
    }

    /// Writes the query for `driver` into an existing buffer.
    pub fn build_into<D: Driver + 'static>(&self, driver: &D, out: &mut AnyQuery) {
        (self.0)(&AnyWriter::new(Box::new(driver.sql_writer())), out);
    }
}

/// Collection of SQL expressions accepted by clauses such as `select`, `group_by`, `order_by`, and `set`.
///
/// Implemented for `cols!(..)`, slices, arrays, cloneable iterators of expressions, single `ColumnRef`/`ColumnDef`, and `NA`.
pub trait ExpressionCollection {
    /// Returns a cloneable iterator over the expressions in this collection.
    fn expr_iter(&self) -> impl Iterator<Item = impl Expression> + Clone;
}

impl<I> ExpressionCollection for I
where
    Self: Clone,
    I: IntoIterator,
    <I as IntoIterator>::Item: Expression,
    <I as IntoIterator>::IntoIter: Clone,
{
    #[allow(refining_impl_trait)]
    fn expr_iter(&self) -> impl Iterator<Item = <I as IntoIterator>::Item> + Clone {
        self.clone().into_iter()
    }
}

impl ExpressionCollection for ColumnRef {
    fn expr_iter(&self) -> impl Iterator<Item = impl Expression> + Clone {
        iter::once(self)
    }
}

impl ExpressionCollection for ColumnDef {
    fn expr_iter(&self) -> impl Iterator<Item = impl Expression> + Clone {
        iter::once(self)
    }
}

/// Placeholder marker for omitted optional builder clauses (and empty wildcard projections in `Sql().select(NA)`).
#[derive(Default, Debug)]
pub struct NA;

impl Dataset for NA {
    fn qualified_columns(&self) -> bool {
        false
    }

    fn write_table_name(
        &self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
    ) {
    }

    fn table_ref(&self) -> TableRef {
        TableRef::default()
    }
}

impl Expression for NA {
    fn write_query(&self, _writer: &dyn SqlWriter, _context: &mut Context, _out: &mut AnyQuery) {}

    fn accept_visitor(
        &self,
        _matcher: &mut dyn ExpressionVisitor,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
    ) -> bool {
        false
    }
}

impl OpPrecedence for NA {
    fn precedence(&self, _writer: &dyn SqlWriter) -> i32 {
        0
    }
}

impl ExpressionCollection for NA {
    fn expr_iter(&self) -> impl Iterator<Item = impl Expression> + Clone {
        iter::empty::<&dyn Expression>()
    }
}
