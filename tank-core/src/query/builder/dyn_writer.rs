use crate::{
    AnyQuery, ColumnDef, Context, CreateSchemaQuery, CreateTableQuery, Dataset, DeleteQuery,
    DropSchemaQuery, DropTableQuery, InsertIntoQuery, SelectQuery, SqlCoreWriter,
    SqlExpressionWriter, SqlFragmentWriter, SqlValueWriter, SqlWriter, UpdateQuery,
    query::builder::view::{
        CreateSchemaView, CreateTableView, DeleteView, DropSchemaView, DropTableView, InsertView,
        SelectView, UpdateView,
    },
};

/// Writer of a [`BoxQueryBuilder`](crate::BoxQueryBuilder).
/// Forwards each statement to the writer of the executing driver.
pub(crate) struct AnyWriter {
    writer: Box<dyn DynWriter>,
}

impl AnyWriter {
    pub(crate) fn new(writer: Box<dyn DynWriter>) -> Self {
        Self { writer }
    }
}

impl SqlWriter for AnyWriter {
    fn write_transaction_begin(&self, out: &mut AnyQuery) {
        self.writer.write_transaction_begin(out);
    }

    fn write_transaction_commit(&self, out: &mut AnyQuery) {
        self.writer.write_transaction_commit(out);
    }

    fn write_transaction_rollback(&self, out: &mut AnyQuery) {
        self.writer.write_transaction_rollback(out);
    }

    fn write_create_schema(&self, out: &mut AnyQuery, query: impl CreateSchemaQuery) {
        self.writer
            .write_create_schema(out, CreateSchemaView::new(&query));
    }

    fn write_drop_schema(&self, out: &mut AnyQuery, query: impl DropSchemaQuery) {
        self.writer
            .write_drop_schema(out, DropSchemaView::new(&query));
    }

    fn write_create_table(&self, out: &mut AnyQuery, query: impl CreateTableQuery) {
        self.writer
            .write_create_table(out, CreateTableView::new(&query));
    }

    fn write_column_comment(&self, context: &mut Context, out: &mut AnyQuery, column: &ColumnDef) {
        self.writer.write_column_comment(context, out, column);
    }

    fn write_drop_table(&self, out: &mut AnyQuery, query: impl DropTableQuery) {
        self.writer
            .write_drop_table(out, DropTableView::new(&query));
    }

    fn write_select<'a, Data>(&self, out: &mut AnyQuery, query: impl SelectQuery<Data>)
    where
        Data: Dataset + 'a,
    {
        SelectView::with(&query, |query| self.writer.write_select(out, query));
    }

    fn write_insert(&self, out: &mut AnyQuery, query: impl InsertIntoQuery) {
        InsertView::with(&query, |query| self.writer.write_insert(out, query));
    }

    fn write_update<Data>(&self, out: &mut AnyQuery, query: impl UpdateQuery<Data>)
    where
        Data: Dataset,
    {
        UpdateView::with(&query, |query| self.writer.write_update(out, query));
    }

    fn write_delete<Data>(&self, out: &mut AnyQuery, query: impl DeleteQuery<Data>)
    where
        Data: Dataset,
    {
        DeleteView::with(&query, |query| self.writer.write_delete(out, query));
    }
}

impl SqlFragmentWriter for AnyWriter {}

impl SqlExpressionWriter for AnyWriter {}

impl SqlValueWriter for AnyWriter {}

impl SqlCoreWriter for AnyWriter {
    fn as_dyn(&self) -> &dyn SqlWriter {
        self
    }
}

/// The statement entry points of [`SqlWriter`], callable through `dyn` with concrete arguments.
pub(crate) trait DynWriter: Send {
    fn write_transaction_begin(&self, out: &mut AnyQuery);
    fn write_transaction_commit(&self, out: &mut AnyQuery);
    fn write_transaction_rollback(&self, out: &mut AnyQuery);
    fn write_create_schema(&self, out: &mut AnyQuery, query: CreateSchemaView<'_>);
    fn write_drop_schema(&self, out: &mut AnyQuery, query: DropSchemaView<'_>);
    fn write_create_table(&self, out: &mut AnyQuery, query: CreateTableView<'_>);
    fn write_column_comment(&self, context: &mut Context, out: &mut AnyQuery, column: &ColumnDef);
    fn write_drop_table(&self, out: &mut AnyQuery, query: DropTableView<'_>);
    fn write_select(&self, out: &mut AnyQuery, query: SelectView<'_>);
    fn write_insert(&self, out: &mut AnyQuery, query: InsertView<'_>);
    fn write_update(&self, out: &mut AnyQuery, query: UpdateView<'_>);
    fn write_delete(&self, out: &mut AnyQuery, query: DeleteView<'_>);
}

impl<W: SqlWriter> DynWriter for W {
    fn write_transaction_begin(&self, out: &mut AnyQuery) {
        SqlWriter::write_transaction_begin(self, out);
    }

    fn write_transaction_commit(&self, out: &mut AnyQuery) {
        SqlWriter::write_transaction_commit(self, out);
    }

    fn write_transaction_rollback(&self, out: &mut AnyQuery) {
        SqlWriter::write_transaction_rollback(self, out);
    }

    fn write_create_schema(&self, out: &mut AnyQuery, query: CreateSchemaView<'_>) {
        SqlWriter::write_create_schema(self, out, query);
    }

    fn write_drop_schema(&self, out: &mut AnyQuery, query: DropSchemaView<'_>) {
        SqlWriter::write_drop_schema(self, out, query);
    }

    fn write_create_table(&self, out: &mut AnyQuery, query: CreateTableView<'_>) {
        SqlWriter::write_create_table(self, out, query);
    }

    fn write_column_comment(&self, context: &mut Context, out: &mut AnyQuery, column: &ColumnDef) {
        SqlWriter::write_column_comment(self, context, out, column);
    }

    fn write_drop_table(&self, out: &mut AnyQuery, query: DropTableView<'_>) {
        SqlWriter::write_drop_table(self, out, query);
    }

    fn write_select(&self, out: &mut AnyQuery, query: SelectView<'_>) {
        SqlWriter::write_select(self, out, query);
    }

    fn write_insert(&self, out: &mut AnyQuery, query: InsertView<'_>) {
        SqlWriter::write_insert(self, out, query);
    }

    fn write_update(&self, out: &mut AnyQuery, query: UpdateView<'_>) {
        SqlWriter::write_update(self, out, query);
    }

    fn write_delete(&self, out: &mut AnyQuery, query: DeleteView<'_>) {
        SqlWriter::write_delete(self, out, query);
    }
}
