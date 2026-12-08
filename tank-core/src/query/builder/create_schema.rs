use crate::{AnyQuery, BoxQueryBuilder, Driver, NA, Query, SqlWriter, TableRef};
use std::marker::PhantomData;

/// CREATE SCHEMA [IF NOT EXISTS] schema
///
/// Use `Sql().create_schema(name)` to start.
pub trait CreateSchemaQuery {
    /// Get the table reference carrying the schema name.
    fn get_table(&self) -> &TableRef;

    /// SQL Fragment `IF NOT EXISTS` is present.
    fn get_not_exists(&self) -> bool;
}

impl<T: CreateSchemaQuery> CreateSchemaQuery for &T {
    fn get_table(&self) -> &TableRef {
        (**self).get_table()
    }

    fn get_not_exists(&self) -> bool {
        (**self).get_not_exists()
    }
}

pub struct CreateSchemaQueryBuilder<Exists> {
    pub(crate) table: TableRef,
    pub(crate) if_not_exists: bool,
    pub(crate) _e: PhantomData<Exists>,
}

impl<E> CreateSchemaQueryBuilder<E> {
    pub const fn get_table(&self) -> &TableRef {
        &self.table
    }

    pub const fn get_not_exists(&self) -> bool {
        self.if_not_exists
    }

    /// Builds the query for `driver`.
    pub fn build<D: Driver>(&self, driver: &D) -> Query<D> {
        let mut query = AnyQuery::default();
        self.write_into(&driver.sql_writer(), &mut query);
        query.into()
    }

    /// Writes the statement into an existing query.
    pub fn write_into(&self, writer: &impl SqlWriter, out: &mut AnyQuery) {
        writer.write_create_schema(out, self);
    }

    /// Erases the builder into a [`BoxQueryBuilder`], to store it and run it later on any executor.
    pub fn boxed(self) -> BoxQueryBuilder
    where
        Self: 'static,
    {
        BoxQueryBuilder::new(move |writer, out| self.write_into(writer, out))
    }
}

impl CreateSchemaQueryBuilder<NA> {
    pub fn if_not_exists(self) -> CreateSchemaQueryBuilder<bool> {
        CreateSchemaQueryBuilder {
            table: self.table,
            if_not_exists: true,
            _e: PhantomData,
        }
    }
}

impl<E> CreateSchemaQuery for CreateSchemaQueryBuilder<E> {
    fn get_table(&self) -> &TableRef {
        self.get_table()
    }

    fn get_not_exists(&self) -> bool {
        self.get_not_exists()
    }
}
