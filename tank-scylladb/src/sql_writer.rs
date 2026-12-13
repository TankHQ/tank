use crate::IsChar;
use anyhow::anyhow;
use futures::future::Either;
use indoc::indoc;
use std::{collections::BTreeMap, fmt::Write, iter};
use tank_core::{
    AnyQuery, ColumnDef, Context, CreateSchemaQuery, Dataset, DeleteQuery, DropSchemaQuery,
    Expression, ExpressionVisitor, Fragment, GenericSqlWriter, InsertIntoQuery, Interval, IsTrue,
    Operand, PrimaryKeyType, Result, SqlCoreWriter, SqlExpressionWriter, SqlFragmentWriter,
    SqlValueWriter, SqlWriter, Value, WriteCall, separated_by,
};
use uuid::Uuid;

/// SQL writer for ScyllaDB/Cassandra dialect.
#[derive(Default)]
pub struct ScyllaDBSqlWriter {
    is_cassandra: bool,
}

pub type CassandraSqlWriter = ScyllaDBSqlWriter;

impl ScyllaDBSqlWriter {
    pub(crate) const fn scylladb() -> Self {
        Self {
            is_cassandra: false,
        }
    }

    pub(crate) const fn cassandra() -> Self {
        Self { is_cassandra: true }
    }
}

impl SqlCoreWriter for ScyllaDBSqlWriter {
    fn as_dyn(&self) -> &dyn SqlWriter {
        self
    }

    fn write_column_overridden_type(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        _column: &ColumnDef,
        types: &BTreeMap<&'static str, &'static str>,
    ) {
        if let Some(t) = if self.is_cassandra {
            types.get("cassandra").or_else(|| types.get("scylladb"))
        } else {
            types.get("scylladb")
        } {
            out.push_str(t);
        }
    }

    fn write_column_type(&self, context: &mut Context, out: &mut AnyQuery, value: &Value<'_>) {
        match value {
            Value::Boolean(..) => out.push_str("BOOLEAN"),
            Value::Int8(..) => out.push_str("TINYINT"),
            Value::Int16(..) => out.push_str("SMALLINT"),
            Value::Int32(..) => out.push_str("INT"),
            Value::Int64(..) => out.push_str("BIGINT"),
            Value::Int128(..) => out.push_str("VARINT"),
            Value::UInt8(..) => out.push_str("SMALLINT"),
            Value::UInt16(..) => out.push_str("INT"),
            Value::UInt32(..) => out.push_str("BIGINT"),
            Value::UInt64(..) => out.push_str("VARINT"),
            Value::UInt128(..) => out.push_str("VARINT"),
            Value::Float32(..) => out.push_str("FLOAT"),
            Value::Float64(..) => out.push_str("DOUBLE"),
            Value::Decimal(..) => out.push_str("DECIMAL"),
            Value::Char(..) => out.push_str("ASCII"),
            Value::Varchar(..) => out.push_str("TEXT"),
            Value::Blob(..) => out.push_str("BLOB"),
            Value::Date(..) => out.push_str("DATE"),
            Value::Time(..) => out.push_str("TIME"),
            Value::Timestamp(..) => out.push_str("TIMESTAMP"),
            Value::TimestampWithTimezone(..) => out.push_str("TIMESTAMP"),
            Value::Interval(..) => out.push_str("DURATION"),
            Value::Uuid(..) => out.push_str("UUID"),
            Value::IpAddr(..) => out.push_str("INET"),
            Value::Array(_, t, ..) => {
                if matches!(t.element, Value::Char(..)) {
                    out.push_str("ASCII");
                } else {
                    out.push_str("VECTOR<");
                    self.write_column_type(context, out, &t.element);
                    let _ = write!(out, ",{}>", t.len);
                }
            }
            Value::List(_, t, ..) => {
                out.push_str("LIST<");
                self.write_column_type(context, out, &t.element);
                out.push('>');
            }
            Value::Map(_, t, ..) => {
                out.push_str("MAP<");
                self.write_column_type(context, out, &t.key);
                out.push(',');
                self.write_column_type(context, out, &t.value);
                out.push('>');
            }
            Value::Json(..) => out.push_str("TEXT"),
            _ => log::error!(
                "Unexpected tank::Value, variant {:?} is not supported",
                value
            ),
        };
    }
}

impl SqlValueWriter for ScyllaDBSqlWriter {
    fn write_value_f32(&self, context: &mut Context, out: &mut AnyQuery, value: f32) {
        if value.is_infinite() {
            if value.is_sign_negative() {
                out.push('-');
            }
            out.push_str("Infinity");
            return;
        }
        GenericSqlWriter::new().write_value_f32(context, out, value);
    }

    fn write_value_f64(&self, context: &mut Context, out: &mut AnyQuery, value: f64) {
        if value.is_infinite() {
            if value.is_sign_negative() {
                out.push('-');
            }
            out.push_str("Infinity");
            return;
        }
        GenericSqlWriter::new().write_value_f64(context, out, value);
    }

    fn write_blob(&self, context: &mut Context, out: &mut AnyQuery, value: &[u8]) {
        let delimiter = if context.fragment == Fragment::Json {
            "\""
        } else {
            ""
        };
        let _ = write!(out, "{delimiter}0x");
        for v in value {
            let _ = write!(out, "{:02X}", v);
        }
        out.push_str(delimiter);
    }

    fn value_interval_units(&self) -> &[(&str, i128)] {
        static UNITS: &[(&str, i128)] = &[
            ("d", Interval::NANOS_IN_DAY),
            ("h", Interval::NANOS_IN_SEC * 3600),
            ("m", Interval::NANOS_IN_SEC * 60),
            ("s", Interval::NANOS_IN_SEC),
            ("us", 1_000),
            ("ns", 1),
        ];
        UNITS
    }

    fn write_interval(&self, _context: &mut Context, out: &mut AnyQuery, value: &Interval) {
        if value.is_zero() {
            out.push_str("0s");
        }
        let mut months = value.months;
        let mut nanos = value.nanos as i128 + value.days as i128 * Interval::NANOS_IN_DAY;
        if months != 0 {
            if months.unsigned_abs() > 48 || months % 12 == 0 {
                let _ = write!(out, "{}y", months / 12);
                months = months % 12;
            }
            if months != 0 {
                let _ = write!(out, "{months}mo");
            }
        }
        for &(name, factor) in self.value_interval_units() {
            let rem = nanos % factor;
            if rem == 0 || (rem != 0 && factor / rem.abs() > 1_000_000) {
                let value = nanos / factor;
                if value != 0 {
                    let _ = write!(out, "{value}{name}");
                    nanos = rem;
                    if nanos == 0 {
                        break;
                    }
                }
            }
        }
    }

    fn write_uuid(&self, context: &mut Context, out: &mut AnyQuery, value: &Uuid) {
        let _ = match context.fragment {
            Fragment::Json | Fragment::JsonKey => write!(out, "\"{value}\""),
            _ => write!(out, "{value}"),
        };
    }

    fn write_list(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &mut dyn Iterator<Item = &dyn Expression>,
        ty: Option<&Value<'_>>,
        is_array: bool,
    ) {
        if is_array && matches!(ty, Some(Value::Char(..))) {
            // Array of characters are stored as ASCII
            let value = match value
                .map(|v| {
                    let mut is_char = IsChar::default();
                    if v.accept_visitor(&mut is_char, self, context, out) {
                        Ok(is_char.value)
                    } else {
                        return Err(anyhow!(
                            "Unexpected error: non char element in an array of char",
                        ));
                    }
                })
                .collect::<Result<String>>()
            {
                Ok(v) => v,
                Err(e) => {
                    log::error!("{e:#}");
                    return;
                }
            };
            self.write_string(context, out, &value);
            return;
        }
        out.push('[');
        separated_by(
            out,
            value,
            |out, v| {
                v.write_query(self, context, out);
            },
            ",",
        );
        out.push(']');
    }
}

impl SqlExpressionWriter for ScyllaDBSqlWriter {
    fn write_call(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        function: &str,
        args: &[&dyn Expression],
    ) {
        match function {
            s if s.eq_ignore_ascii_case("current_date") && args.is_empty() => {
                out.push_str("currentDate()");
            }
            s if s.eq_ignore_ascii_case("current_timestamp") && args.is_empty() => {
                out.push_str("currentTimestamp()");
            }
            s if s.eq_ignore_ascii_case("current_timestamp_ms") && args.is_empty() => {
                out.push_str("toUnixTimestamp(currentTimestamp())");
            }
            s if s.eq_ignore_ascii_case("unix_timestamp_ms") => {
                if let [arg] = args {
                    out.push_str("toUnixTimestamp(");
                    arg.write_query(self, context, out);
                    out.push(')');
                } else {
                    WriteCall.visit_operand(self, context, out, &Operand::Call(function, args));
                }
            }
            _ => {
                WriteCall.visit_operand(self, context, out, &Operand::Call(function, args));
            }
        }
    }
}

impl SqlFragmentWriter for ScyllaDBSqlWriter {
    fn write_create_table_column_fragment(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        column: &ColumnDef,
    ) {
        self.write_identifier(context, out, &column.name(), true);
        out.push(' ');
        let len = out.len();
        self.write_column_overridden_type(context, out, column, &column.type_override);
        let didnt_write_type = out.len() == len;
        if didnt_write_type {
            SqlCoreWriter::write_column_type(self, context, out, &column.value);
        }
        if column.primary_key == PrimaryKeyType::PrimaryKey {
            // Composite primary key will be printed elsewhere
            out.push_str(" PRIMARY KEY");
        }
    }

    fn write_create_table_primary_key_fragment<'a, It>(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        primary_key: It,
    ) where
        Self: Sized,
        It: IntoIterator<Item = &'a ColumnDef>,
        It::IntoIter: Clone,
    {
        let primary_key = primary_key.into_iter();
        let mut parentheses_closed = false;
        out.push_str(",\nPRIMARY KEY (");
        let has_clustering = primary_key
            .clone()
            .find(|v: &&'a ColumnDef| v.clustering_key)
            .is_some();
        if has_clustering {
            out.push('(');
        }
        let mut primary_key = primary_key.into_iter().peekable();
        while let Some(col) = primary_key.next() {
            self.write_identifier(
                &mut context
                    .switch_fragment(Fragment::SqlCreateTablePrimaryKey)
                    .current,
                out,
                col.name(),
                true,
            );
            if let Some(next) = primary_key.peek() {
                if next.clustering_key && !parentheses_closed {
                    out.push(')');
                    parentheses_closed = true;
                }
                out.push(',');
            }
        }
        out.push(')');
    }
}

impl SqlWriter for ScyllaDBSqlWriter {
    fn write_transaction_begin(&self, out: &mut AnyQuery) {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str("BEGIN BATCH");
    }

    fn write_transaction_commit(&self, out: &mut AnyQuery) {
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str("APPLY BATCH;");
    }

    fn write_transaction_rollback(&self, _out: &mut AnyQuery) {}

    fn write_create_schema(&self, out: &mut AnyQuery, query: impl CreateSchemaQuery)
    where
        Self: Sized,
    {
        let table = query.get_table();
        out.buffer().reserve(128 + table.schema.len());
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str("CREATE KEYSPACE ");
        let mut context = Context::new(Fragment::SqlCreateSchema, table.qualified_columns());
        if query.get_not_exists() {
            out.push_str("IF NOT EXISTS ");
        }
        self.write_identifier(&mut context, out, &table.schema, true);
        out.push('\n');
        out.push_str(indoc! {r#"
            WITH replication = {
                'class': 'SimpleStrategy',
                'replication_factor': 1
            };
        "#});
    }

    fn write_drop_schema(&self, out: &mut AnyQuery, query: impl DropSchemaQuery)
    where
        Self: Sized,
    {
        let table = query.get_table();
        let mut context = Context::new(Fragment::SqlDropSchema, table.qualified_columns());
        out.buffer().reserve(32 + table.schema.len());
        if !out.is_empty() {
            out.push('\n');
        }
        out.push_str("DROP KEYSPACE ");
        if query.get_exists() {
            out.push_str("IF EXISTS ");
        }
        self.write_identifier(&mut context, out, &table.schema, true);
        out.push(';');
    }

    fn write_column_comment(
        &self,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _column: &ColumnDef,
    ) {
    }

    fn write_insert(&self, out: &mut AnyQuery, query: impl InsertIntoQuery)
    where
        Self: Sized,
    {
        let (table, columns) = (query.get_table(), query.get_columns());
        let Either::Left(rows) = query.get_values() else {
            log::error!("ScyllaDB/Cassandra does not support INSERT ... SELECT");
            return;
        };
        let mut rows = rows.into_iter().peekable();
        let Some(row) = rows.next() else {
            return;
        };
        let multiple = rows.peek().is_some();
        out.buffer().reserve(
            rows.size_hint()
                .0
                .saturating_add(1)
                .saturating_mul(64_usize.saturating_add(columns.len().saturating_mul(32))),
        );
        if multiple {
            self.write_transaction_begin(out);
        }
        // CQL inserts one row per statement, INSERT is already an upsert.
        for row in iter::once(row).chain(rows) {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str("INSERT INTO ");
            let mut context = Context::new(Fragment::SqlInsertInto, table.qualified_columns());
            self.write_table_ref(&mut context, out, table);
            out.push_str(" (");
            separated_by(
                out,
                columns,
                |out, column| self.write_identifier(&mut context, out, column.name(), true),
                ", ",
            );
            let mut context = context.switch_fragment(Fragment::SqlInsertIntoValues);
            out.push_str(") VALUES\n(");
            separated_by(
                out,
                row,
                |out, expr| expr.write_query(self, &mut context.current, out),
                ", ",
            );
            out.push_str(");");
        }
        if multiple {
            self.write_transaction_commit(out);
        }
    }

    fn write_delete<Data>(&self, out: &mut AnyQuery, query: impl DeleteQuery<Data>)
    where
        Self: Sized,
        Data: Dataset,
    {
        let table = query.get_from().table_ref();
        out.buffer().reserve(128);
        let mut context = Context::new(Fragment::SqlDeleteFrom, false);
        let Some(condition) = query.get_where() else {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str("DELETE FROM ");
            self.write_table_ref(&mut context, out, &table);
            out.push_str("\nWHERE false;");
            return;
        };
        let is_true = condition.accept_visitor(&mut IsTrue, self, &mut context, out);
        if is_true {
            out.push_str("TRUNCATE ");
        } else {
            out.buffer()
                .reserve(128 + table.schema.len() + table.name.len());
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str("DELETE FROM ");
        }
        self.write_table_ref(&mut context, out, &table);
        if !is_true {
            out.push_str("\nWHERE ");
            condition.write_query(
                self,
                &mut context
                    .switch_fragment(Fragment::SqlDeleteFromWhere)
                    .current,
                out,
            );
        }
        out.push(';');
    }
}
