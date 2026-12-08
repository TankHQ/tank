use crate::{
    AnyQuery, BoxQueryBuilder, ColumnDef, Driver, NA, PrimaryKeyType, Query, SqlWriter, TableRef,
};
use std::{borrow::Cow, marker::PhantomData};

/// `CREATE TABLE [IF NOT EXISTS] table (columns, [PRIMARY KEY (columns)], [UNIQUE (columns)], ...)`
///
/// Start with `Sql().create_table(Entity::table())` or `Sql().create_table(("schema", "table"))`.
pub trait CreateTableQuery {
    /// Get the table metadata.
    fn get_table(&self) -> &TableRef;

    /// SQL Fragment `IF NOT EXISTS` is present.
    fn get_not_exists(&self) -> bool;
}

impl<T: CreateTableQuery> CreateTableQuery for &T {
    fn get_table(&self) -> &TableRef {
        (**self).get_table()
    }

    fn get_not_exists(&self) -> bool {
        (**self).get_not_exists()
    }
}

/// Typed builder for `CREATE TABLE` statements, enforcing clause order at compile time:
/// `create_table` -> `if_not_exists` -> `columns` -> `primary_key` -> `unique`.
///
/// Start with [`Sql::create_table`](crate::Sql::create_table).
pub struct CreateTableQueryBuilder<Exists = NA, Columns = NA, PrimaryKey = NA, Unique = NA> {
    pub(crate) table: TableRef,
    pub(crate) if_not_exists: bool,
    pub(crate) _state: PhantomData<(Exists, Columns, PrimaryKey, Unique)>,
}

impl<E, C, P, U> CreateTableQueryBuilder<E, C, P, U> {
    /// Adds a table-level `UNIQUE (...)` constraint from column names. May be called multiple times.
    ///
    /// Eg: `.unique(["sector", "slot"])` or `.unique([User::email])`.
    pub fn unique<Name: AsRef<str>>(
        mut self,
        names: impl IntoIterator<Item = Name>,
    ) -> CreateTableQueryBuilder<E, bool, P, bool> {
        let indices = self.indices(names);
        self.table.unique.to_mut().push(indices.into());
        CreateTableQueryBuilder {
            table: self.table,
            if_not_exists: self.if_not_exists,
            _state: PhantomData,
        }
    }

    /// Returns the table metadata, including columns and constraints.
    pub const fn get_table(&self) -> &TableRef {
        &self.table
    }

    /// Returns whether `IF NOT EXISTS` is set.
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
        writer.write_create_table(out, self);
    }

    /// Erases the builder into a [`BoxQueryBuilder`], to store it and run it later on any executor.
    pub fn boxed(self) -> BoxQueryBuilder
    where
        Self: 'static,
    {
        BoxQueryBuilder::new(move |writer, out| self.write_into(writer, out))
    }

    /// Set the key indices and give the PK columns the matching role.
    fn update_primary_key(&mut self, indices: Vec<usize>) {
        let role = if indices.len() == 1 {
            PrimaryKeyType::PrimaryKey
        } else {
            PrimaryKeyType::PartOfPrimaryKey
        };
        for (i, column) in self.table.columns.to_mut().iter_mut().enumerate() {
            column.primary_key = if indices.contains(&i) {
                role
            } else {
                PrimaryKeyType::None
            };
        }
        self.table.primary_key = indices.into();
    }

    fn indices<Name: AsRef<str>>(&self, names: impl IntoIterator<Item = Name>) -> Vec<usize> {
        names
            .into_iter()
            .filter_map(|name| {
                let name = name.as_ref();
                let index = self.table.columns.iter().position(|c| c.name() == name);
                if index.is_none() {
                    log::error!("Column `{name}` is not defined in the table");
                }
                index
            })
            .collect()
    }
}

impl<E, C> CreateTableQueryBuilder<E, C, NA, NA> {
    /// Sets the primary key in explicit key order from column names, replacing any column-level `.primary_key()` marks.
    ///
    /// Eg: `.primary_key(["region", "unit_id"])` or `.primary_key([User::id])`.
    pub fn primary_key<Name: AsRef<str>>(
        mut self,
        names: impl IntoIterator<Item = Name>,
    ) -> CreateTableQueryBuilder<E, bool, bool, NA> {
        let indices = self.indices(names);
        self.update_primary_key(indices);
        CreateTableQueryBuilder {
            table: self.table,
            if_not_exists: self.if_not_exists,
            _state: PhantomData,
        }
    }
}

impl<E> CreateTableQueryBuilder<E, NA, NA, NA> {
    /// Defines the table columns from [`ColumnDef`] items and collects any marked primary keys.
    ///
    /// Eg: `.columns([ColumnDef::from_type::<i32>("id").primary_key(), ColumnDef::from_type::<String>("name")])`.
    pub fn columns(
        mut self,
        columns: impl IntoIterator<Item = ColumnDef>,
    ) -> CreateTableQueryBuilder<E, bool, NA, NA> {
        let table_name = self.table.name.clone();
        let schema_name = self.table.schema.clone();
        self.table.columns = Cow::Owned(
            columns
                .into_iter()
                .map(|mut column| {
                    if column.column_ref.table.is_empty() {
                        column.column_ref.table = table_name.clone();
                    }
                    if column.column_ref.schema.is_empty() {
                        column.column_ref.schema = schema_name.clone();
                    }
                    column
                })
                .collect(),
        );
        self.table.unique = Cow::Borrowed(&[]);
        let marked = self
            .table
            .columns
            .iter()
            .enumerate()
            .filter(|(_, c)| c.primary_key != PrimaryKeyType::None)
            .map(|(i, _)| i)
            .collect();
        self.update_primary_key(marked);
        CreateTableQueryBuilder {
            table: self.table,
            if_not_exists: self.if_not_exists,
            _state: PhantomData,
        }
    }
}

impl CreateTableQueryBuilder<NA, NA, NA, NA> {
    /// Adds `IF NOT EXISTS` to guard repeated table creation. Must be called right after `.create_table(..)`.
    pub fn if_not_exists(self) -> CreateTableQueryBuilder<bool, NA, NA, NA> {
        CreateTableQueryBuilder {
            table: self.table,
            if_not_exists: true,
            _state: PhantomData,
        }
    }
}

impl<E, C, P, U> CreateTableQuery for CreateTableQueryBuilder<E, C, P, U> {
    fn get_table(&self) -> &TableRef {
        self.get_table()
    }

    fn get_not_exists(&self) -> bool {
        self.get_not_exists()
    }
}
