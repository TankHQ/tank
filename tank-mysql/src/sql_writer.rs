use crate::{JsonPathStep, WriteJsonChain};
use std::{
    collections::{BTreeMap, HashMap},
    fmt::Write,
};
use tank_core::{
    AnyQuery, BinaryOp, BinaryOpType, ColumnDef, Context, EitherIterator, Error, Expression,
    ExpressionVisitor, ExtractType, Fragment, GenericSqlWriter, Interval, IsJsonAccess, Operand,
    PrimaryKeyType, SqlCoreWriter, SqlExpressionWriter, SqlFragmentWriter, SqlValueWriter,
    SqlWriter, Value, WriteBinaryOp, WriteCall, separated_by, write_escaped,
};
use time::{OffsetDateTime, PrimitiveDateTime};

/// SQL writer for the MySQL dialect.
#[derive(Default)]
pub struct MySQLSqlWriter {
    is_mariadb: bool,
}

/// SQL writer for the MariaDB dialect.
///
/// Uses MariaDB's native `UUID` column type (available since MariaDB 10.7) instead of `CHAR(36)`.
pub type MariaDBSqlWriter = MySQLSqlWriter;

impl MySQLSqlWriter {
    const DEFAULT_PK_VARCHAR_TYPE: &'static str = "VARCHAR(60)";

    pub(crate) const fn mysql() -> Self {
        Self { is_mariadb: false }
    }

    pub(crate) const fn mariadb() -> Self {
        Self { is_mariadb: true }
    }

    fn write_json_path_op(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) {
        let as_text = matches!(
            value.op,
            BinaryOpType::JsonAccessText | BinaryOpType::Indexing
        );
        let mut root_buf = AnyQuery::with_capacity(32);
        let mut chain = WriteJsonChain(Vec::new());
        chain.visit_binary_op(self, context, &mut root_buf, value);
        let all_static = chain.0.iter().all(|s| matches!(s, JsonPathStep::Static(_)));
        if all_static {
            out.push_str(if as_text {
                "JSON_VALUE("
            } else {
                "JSON_EXTRACT("
            });
            out.push_str(root_buf.as_str().as_ref());
            out.push_str(", ");
            let mut path = String::from("$");
            for step in &chain.0 {
                if let JsonPathStep::Static(key) = step {
                    WriteJsonChain::append_step(key, &mut path);
                }
            }
            self.write_string(context, out, &path);
            out.push(')');
        } else {
            // MySQL requires a string literal path in `JSON_VALUE`, while MariaDB accepts `CONCAT(...)`.
            let use_mysql_unquote = as_text && !self.is_mariadb;
            if use_mysql_unquote {
                out.push_str("JSON_UNQUOTE(NULLIF(");
            }
            out.push_str(if as_text && self.is_mariadb {
                "JSON_VALUE("
            } else {
                "JSON_EXTRACT("
            });
            out.push_str(root_buf.as_str().as_ref());
            out.push_str(", CONCAT('$'");
            for step in &chain.0 {
                match step {
                    JsonPathStep::Static(key) => {
                        let mut frag = String::new();
                        WriteJsonChain::append_step(key, &mut frag);
                        out.push_str(", ");
                        self.write_string(context, out, &frag);
                    }
                    JsonPathStep::DynamicKey(expr) => {
                        out.push_str(", '.\"', REPLACE(REPLACE(");
                        out.push_str(expr);
                        out.push_str(", '\\\\', '\\\\\\\\'), '\"', '\\\\\"'), '\"'");
                    }
                    JsonPathStep::DynamicIndex(expr) => {
                        out.push_str(", '[', ");
                        out.push_str(expr);
                        out.push_str(", ']'");
                    }
                }
            }
            out.push_str("))");
            if use_mysql_unquote {
                out.push_str(", CAST('null' AS JSON)))");
            }
        }
    }

    /// Wrap the JSON emitted at `start` in a SQL string literal, escaping the
    /// characters that would otherwise terminate or alter it.
    fn quote_json_literal(out: &mut AnyQuery, start: usize) {
        let body = out.buffer().split_off(start);
        out.push('\'');
        for c in body.chars() {
            match c {
                '\'' => out.push_str("''"),
                '\\' => out.push_str("\\\\"),
                c => out.push(c),
            }
        }
        out.push('\'');
    }
}

impl SqlCoreWriter for MySQLSqlWriter {
    fn as_dyn(&self) -> &dyn SqlWriter {
        self
    }

    fn write_identifier(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        value: &str,
        quoted: bool,
    ) {
        if quoted {
            out.push('`');
            write_escaped(out, value, '`', "``");
            out.push('`');
        } else {
            out.push_str(value);
        }
    }

    fn write_column_overridden_type(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        column: &ColumnDef,
        types: &BTreeMap<&'static str, &'static str>,
    ) {
        if let Some(t) = if self.is_mariadb {
            types.get("mariadb").or_else(|| types.get("mysql"))
        } else {
            types.get("mysql")
        }
        .copied()
        .or_else(|| {
            if matches!(column.value, Value::Varchar(..))
                && column.primary_key != PrimaryKeyType::None
            {
                Some(Self::DEFAULT_PK_VARCHAR_TYPE)
            } else {
                None
            }
        }) {
            out.push_str(t);
        }
    }

    fn write_column_type(&self, context: &mut Context, out: &mut AnyQuery, value: &Value) {
        if context.fragment == Fragment::Casting {
            match value {
                Value::Int8(..)
                | Value::Int16(..)
                | Value::Int32(..)
                | Value::Int64(..)
                | Value::Int128(..) => {
                    out.push_str("SIGNED");
                    return;
                }
                Value::UInt8(..)
                | Value::UInt16(..)
                | Value::UInt32(..)
                | Value::UInt64(..)
                | Value::UInt128(..) => {
                    out.push_str("UNSIGNED");
                    return;
                }
                Value::Char(..) | Value::Varchar(..) => {
                    out.push_str("CHAR");
                    return;
                }
                _ => {}
            }
        }
        match value {
            Value::Boolean(..) => out.push_str("BOOLEAN"),
            Value::Int8(..) => out.push_str("TINYINT"),
            Value::Int16(..) => out.push_str("SMALLINT"),
            Value::Int32(..) => out.push_str("INTEGER"),
            Value::Int64(..) => out.push_str("BIGINT"),
            Value::Int128(..) => out.push_str("NUMERIC(39)"),
            Value::UInt8(..) => out.push_str("TINYINT UNSIGNED"),
            Value::UInt16(..) => out.push_str("SMALLINT UNSIGNED"),
            Value::UInt32(..) => out.push_str("INTEGER UNSIGNED"),
            Value::UInt64(..) => out.push_str("BIGINT UNSIGNED"),
            Value::UInt128(..) => out.push_str("NUMERIC(39) UNSIGNED"),
            Value::Float32(..) => out.push_str("FLOAT"),
            Value::Float64(..) => out.push_str("DOUBLE"),
            Value::Decimal(_, precision, scale, ..) => {
                out.push_str("DECIMAL");
                if (precision, scale) != (&0, &0) {
                    let _ = write!(out, "({},{})", precision, scale);
                }
            }
            Value::Char(..) => out.push_str("CHAR(1)"),
            Value::Varchar(..) => out.push_str("TEXT"),
            Value::Blob(..) => out.push_str("BLOB"),
            Value::Date(..) => out.push_str("DATE"),
            Value::Time(..) => out.push_str("TIME(6)"),
            Value::Timestamp(..) => out.push_str("DATETIME"),
            Value::TimestampWithTimezone(..) => out.push_str("DATETIME"),
            Value::Interval(..) => out.push_str("TIME(6)"),
            Value::Uuid(..) => out.push_str(if self.is_mariadb { "UUID" } else { "CHAR(36)" }),
            Value::IpAddr(..) => out.push_str(if self.is_mariadb {
                "INET6"
            } else {
                "VARCHAR(45)"
            }),
            Value::Array(..) => out.push_str("JSON"),
            Value::List(..) => out.push_str("JSON"),
            Value::Map(..) => out.push_str("JSON"),
            Value::Json(..) => out.push_str("JSON"),
            _ => log::error!("Unexpected tank::Value, MySQL does not support {value:?}"),
        };
    }
}

impl SqlValueWriter for MySQLSqlWriter {
    fn write_value_f32(&self, context: &mut Context, out: &mut AnyQuery, value: f32) {
        if value.is_infinite() || value.is_nan() {
            if value.is_infinite() {
                log::error!(
                    "MySQL does not support float infinite values, will write NULL instead"
                );
            } else {
                log::warn!("MySQL does not support float NaN values, will write NULL instead");
            }
            self.write_null(context, out);
            return;
        }
        GenericSqlWriter::new().write_value_f32(context, out, value);
    }

    fn write_value_f64(&self, context: &mut Context, out: &mut AnyQuery, value: f64) {
        if value.is_infinite() || value.is_nan() {
            if value.is_infinite() {
                log::error!(
                    "MySQL does not support float infinite values, will write NULL instead"
                );
            } else {
                log::warn!("MySQL does not support float NaN values, will write NULL instead");
            }
            self.write_null(context, out);
            return;
        }
        GenericSqlWriter::new().write_value_f64(context, out, value);
    }

    fn write_string(&self, context: &mut Context, out: &mut AnyQuery, value: &str) {
        if matches!(
            context.fragment,
            Fragment::None | Fragment::ParameterBinding
        ) {
            out.push_str(value);
            return;
        }
        if matches!(context.fragment, Fragment::Json | Fragment::JsonKey) {
            match serde_json::to_string(value) {
                Ok(s) => out.push_str(&s),
                Err(e) => {
                    let error = Error::new(e).context("Failed to serialize string as JSON");
                    log::error!("{error:#}");
                }
            }
            return;
        }
        out.push('\'');
        for c in value.chars() {
            match c {
                '\'' => out.push_str("''"),
                '\\' => out.push_str("\\\\"),
                _ => out.push(c),
            }
        }
        out.push('\'');
    }

    fn write_blob(&self, context: &mut Context, out: &mut AnyQuery, value: &[u8]) {
        if matches!(context.fragment, Fragment::Json | Fragment::JsonKey) {
            // JSON has no binary type, a hex string round-trips through `Box<[u8]>`.
            out.push('"');
            for b in value {
                let _ = write!(out, "{b:02X}");
            }
            out.push('"');
            return;
        }
        out.push_str("X'");
        for b in value {
            let _ = write!(out, "{b:02X}");
        }
        out.push('\'');
    }

    fn write_timestamptz(&self, context: &mut Context, out: &mut AnyQuery, value: &OffsetDateTime) {
        let d = match context.fragment {
            Fragment::None | Fragment::ParameterBinding => "",
            Fragment::Json | Fragment::JsonKey => "\"",
            _ => "'",
        };
        let mut context = context.switch_fragment(Fragment::Timestamp);
        out.push_str(d);
        let value = value.to_utc();
        self.write_timestamp(
            &mut context.current,
            out,
            &PrimitiveDateTime::new(value.date(), value.time()),
        );
        out.push_str(d);
    }

    fn write_interval(&self, context: &mut Context, out: &mut AnyQuery, value: &Interval) {
        let d = match context.fragment {
            Fragment::None | Fragment::ParameterBinding | Fragment::Timestamp => "",
            Fragment::Json | Fragment::JsonKey => "\"",
            _ => "'",
        };
        let (h, m, s, ns) = value.as_hmsns();
        let sign = if h < 0 || m < 0 || s < 0 || ns < 0 {
            "-"
        } else {
            ""
        };
        let mut subsecond = ns.unsigned_abs();
        let mut width = 9;
        while width > 1 && subsecond % 10 == 0 {
            subsecond /= 10;
            width -= 1;
        }
        let _ = write!(
            out,
            "{d}{sign}{:02}:{:02}:{:02}.{subsecond:0width$}{d}",
            h.unsigned_abs(),
            m.unsigned_abs(),
            s.unsigned_abs(),
        );
    }

    fn write_list(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &mut dyn Iterator<Item = &dyn Expression>,
        _t: Option<&Value>,
        _is_array: bool,
    ) {
        let is_json = matches!(context.fragment, Fragment::Json | Fragment::JsonKey);
        let mut context = context.switch_fragment(Fragment::Json);
        let start = out.len();
        out.push('[');
        separated_by(
            out,
            value,
            |out, v| {
                v.write_query(self, &mut context.current, out);
            },
            ",",
        );
        out.push(']');
        if !is_json {
            Self::quote_json_literal(out, start);
        }
    }

    fn write_map(&self, context: &mut Context, out: &mut AnyQuery, value: &HashMap<Value, Value>) {
        let inside_string = context.fragment == Fragment::Json;
        let mut context = context.switch_fragment(Fragment::Json);
        let start = out.len();
        out.push('{');
        separated_by(
            out,
            value,
            |out, (k, v)| {
                {
                    let mut context = context.current.switch_fragment(Fragment::JsonKey);
                    self.write_value(&mut context.current, out, k);
                }
                out.push(':');
                self.write_value(&mut context.current, out, v);
            },
            ",",
        );
        out.push('}');
        if !inside_string {
            Self::quote_json_literal(out, start);
        }
    }
}

impl SqlExpressionWriter for MySQLSqlWriter {
    fn write_binary_op(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) {
        match value.op {
            // MySQL and MariaDB store arrays, lists, and maps as JSON (0-based).
            BinaryOpType::Indexing | BinaryOpType::JsonAccess | BinaryOpType::JsonAccessText => {
                self.write_json_path_op(context, out, value);
            }
            BinaryOpType::Cast => {
                let mut is_json = IsJsonAccess::default();
                let mut target_ty = ExtractType::default();
                if value.lhs.accept_visitor(&mut is_json, self, context, out)
                    && is_json.as_text
                    && value.rhs.accept_visitor(&mut target_ty, self, context, out)
                    && matches!(target_ty.0, Some(Value::Boolean(..)))
                {
                    // MySQL and MariaDB reject `CAST(x AS BOOLEAN)` and do not convert `'true'` via SIGNED.
                    out.push_str("CASE (");
                    value.lhs.write_query(self, context, out);
                    out.push_str(
                        ") WHEN 'true' THEN TRUE WHEN '1' THEN TRUE WHEN 'false' THEN FALSE WHEN '0' THEN FALSE END",
                    );
                } else {
                    WriteBinaryOp.visit_binary_op(self, context, out, value);
                }
            }
            _ => {
                WriteBinaryOp.visit_binary_op(self, context, out, value);
            }
        }
    }

    fn write_call(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        function: &str,
        args: &[&dyn Expression],
    ) {
        match function {
            s if s.eq_ignore_ascii_case("current_date") && args.is_empty() => {
                out.push_str("UTC_DATE()");
            }
            s if s.eq_ignore_ascii_case("current_timestamp") && args.is_empty() => {
                out.push_str("UTC_TIMESTAMP()");
            }
            s if s.eq_ignore_ascii_case("current_timestamp_ms") && args.is_empty() => {
                out.push_str("CAST(UNIX_TIMESTAMP(NOW(3)) * 1000 AS UNSIGNED)");
            }
            s if s.eq_ignore_ascii_case("unix_timestamp_ms") => {
                if let [arg] = args {
                    out.push_str("CAST(UNIX_TIMESTAMP(");
                    arg.write_query(self, context, out);
                    out.push_str(") * 1000 AS SIGNED)");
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

impl SqlFragmentWriter for MySQLSqlWriter {
    fn write_column_comment_inline(
        &self,
        mut context: &mut Context,
        out: &mut AnyQuery,
        column: &ColumnDef,
    ) {
        out.push_str(" COMMENT ");
        self.write_string(&mut context, out, column.comment);
    }

    fn write_insert_update_fragment<'a>(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        primary_key: impl Iterator<Item = &'a ColumnDef> + Clone,
        columns: impl Iterator<Item = &'a ColumnDef> + Clone,
    ) where
        Self: Sized,
    {
        if primary_key.clone().next().is_none() {
            return;
        }
        out.push_str("\nON DUPLICATE KEY UPDATE");
        let mut update_cols = columns
            .clone()
            .filter(|c| !primary_key.clone().any(|pk| pk.name() == c.name()))
            .peekable();
        // Without other columns, assigning the key to itself makes the conflict a no-op.
        let update_cols = if update_cols.peek().is_some() {
            EitherIterator::Left(update_cols)
        } else {
            EitherIterator::Right(
                columns.filter(|c| primary_key.clone().any(|pk| pk.name() == c.name())),
            )
        };
        separated_by(
            out,
            update_cols,
            |out, v| {
                self.write_identifier(context, out, v.name(), true);
                out.push_str(" = VALUES(");
                self.write_identifier(context, out, v.name(), true);
                out.push(')');
            },
            ",\n",
        );
    }

    fn write_limit_offset(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        limit: Option<u32>,
        offset: Option<u32>,
    ) {
        // MySQL requires LIMIT before OFFSET. u64::MAX is its documented unbounded count.
        if limit.is_none() && offset.is_some() {
            let _ = write!(out, "\nLIMIT {}", u64::MAX);
        }
        GenericSqlWriter.write_limit_offset(context, out, limit, offset);
    }
}

impl SqlWriter for MySQLSqlWriter {
    fn write_column_comment(
        &self,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _column: &ColumnDef,
    ) {
    }
}
