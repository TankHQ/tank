use crate::{AnyQuery, BoxQueryBuilder, Driver, NA, Query, SqlWriter, TableRef};
use std::marker::PhantomData;

/// `DROP SCHEMA [IF EXISTS] schema`
///
/// Start with `Sql().drop_schema(name)`.
pub trait DropSchemaQuery {
    /// Get the table reference carrying the schema name.
    fn get_table(&self) -> &TableRef;

    /// SQL Fragment `IF EXISTS` is present.
    fn get_exists(&self) -> bool;
}

impl<T: DropSchemaQuery> DropSchemaQuery for &T {
    fn get_table(&self) -> &TableRef {
        (**self).get_table()
    }

    fn get_exists(&self) -> bool {
        (**self).get_exists()
    }
}

/// Typed builder for `DROP SCHEMA` statements (rendered as `DROP DATABASE` on ClickHouse/chDB and `DROP KEYSPACE` on ScyllaDB/Cassandra).
///
/// Start with [`Sql::drop_schema`](crate::Sql::drop_schema).
pub struct DropSchemaQueryBuilder<Exists> {
    pub(crate) table: TableRef,
    pub(crate) if_exists: bool,
    pub(crate) _e: PhantomData<Exists>,
}

impl<E> DropSchemaQueryBuilder<E> {
    /// Returns the table reference carrying the schema name.
    pub const fn get_table(&self) -> &TableRef {
        &self.table
    }

    /// Returns whether `IF EXISTS` is set.
    pub const fn get_exists(&self) -> bool {
        self.if_exists
    }

    /// Builds the query for `driver`.
    pub fn build<D: Driver>(&self, driver: &D) -> Query<D> {
        let mut query = AnyQuery::default();
        self.write_into(&driver.sql_writer(), &mut query);
        query.into()
    }

    /// Writes the statement into an existing query.
    pub fn write_into(&self, writer: &impl SqlWriter, out: &mut AnyQuery) {
        writer.write_drop_schema(out, self);
    }

    /// Erases the builder into a [`BoxQueryBuilder`], to store it and run it later on any executor.
    pub fn boxed(self) -> BoxQueryBuilder
    where
        Self: 'static,
    {
        BoxQueryBuilder::new(move |writer, out| self.write_into(writer, out))
    }
}

impl DropSchemaQueryBuilder<NA> {
    /// Adds `IF EXISTS` to ignore missing schemas.
    pub fn if_exists(self) -> DropSchemaQueryBuilder<bool> {
        DropSchemaQueryBuilder {
            table: self.table,
            if_exists: true,
            _e: PhantomData,
        }
    }
}

impl<E> DropSchemaQuery for DropSchemaQueryBuilder<E> {
    fn get_table(&self) -> &TableRef {
        self.get_table()
    }

    fn get_exists(&self) -> bool {
        self.get_exists()
    }
}
