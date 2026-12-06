use std::collections::{BTreeMap, HashMap};
use tank_core::{
    AnyQuery, BinaryOp, BinaryOpType, ColumnDef, Context, Expression, ExpressionVisitor,
    GenericSqlWriter, Interval, IsLambda, JsonKey, Operand, SqlCoreWriter, SqlExpressionWriter,
    SqlFragmentWriter, SqlValueWriter, SqlWriter, Value, WriteBinaryOp, WriteCall,
    WriteOneBasedIndexing, possibly_parenthesized, separated_by,
};

/// SQL writer for the DuckDB dialect.
///
/// Emits DuckDB specific SQL syntax to maintain compatibility with tank operations.
#[derive(Default)]
pub struct DuckDBSqlWriter {}

impl SqlCoreWriter for DuckDBSqlWriter {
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
        if let Some(t) = types.get("duckdb") {
            out.push_str(t);
        }
    }

    fn write_column_type(&self, context: &mut Context, out: &mut AnyQuery, value: &Value<'_>) {
        match value {
            Value::IpAddr(..) => out.push_str("INET"),
            Value::Struct(_, t) => {
                out.push_str("STRUCT(");
                separated_by(
                    out,
                    t.fields.iter(),
                    |out, (name, ty)| {
                        self.write_identifier(context, out, name, true);
                        out.push(' ');
                        self.write_column_type(context, out, ty);
                    },
                    ", ",
                );
                out.push(')');
            }
            _ => GenericSqlWriter.write_column_type(context, out, value),
        }
    }
}

impl SqlValueWriter for DuckDBSqlWriter {
    fn value_interval_units(&self) -> &[(&str, i128)] {
        static UNITS: &[(&str, i128)] = &[
            ("DAY", Interval::NANOS_IN_DAY),
            ("HOUR", Interval::NANOS_IN_SEC * 3600),
            ("MINUTE", Interval::NANOS_IN_SEC * 60),
            ("SECOND", Interval::NANOS_IN_SEC),
            ("MICROSECOND", 1_000),
        ];
        UNITS
    }

    fn write_map(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &HashMap<Value<'_>, Value<'_>>,
    ) {
        out.push_str("MAP{");
        separated_by(
            out,
            value,
            |out, (k, v)| {
                self.write_value(context, out, k);
                out.push(':');
                self.write_value(context, out, v);
            },
            ",",
        );
        out.push('}');
    }
}

impl SqlExpressionWriter for DuckDBSqlWriter {
    fn expression_binary_op_precedence(&self, value: &BinaryOpType) -> i32 {
        match value {
            // DuckDB binds `IS`, `IN`, `LIKE`, and `GLOB` tighter than `->` and `->>`.
            BinaryOpType::JsonAccess | BinaryOpType::JsonAccessText => 350,
            _ => GenericSqlWriter.expression_binary_op_precedence(value),
        }
    }

    fn write_binary_op(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) {
        match value.op {
            BinaryOpType::Indexing => {
                WriteOneBasedIndexing.visit_binary_op(self, context, out, value);
            }
            BinaryOpType::JsonAccess | BinaryOpType::JsonAccessText => {
                // DuckDB parses bare string RHS as a JSONPath, so keys with special chars need `$."..."`.
                if let Some(ref key @ JsonKey::Str(ref s)) = JsonKey::extract(value.rhs)
                    && !JsonKey::is_simple_ident(s)
                {
                    let precedence = self.expression_binary_op_precedence(&value.op);
                    possibly_parenthesized!(
                        out,
                        value.lhs.precedence(self) < precedence,
                        value.lhs.write_query(self, context, out)
                    );
                    out.push_str(if value.op == BinaryOpType::JsonAccessText {
                        " ->> "
                    } else {
                        " -> "
                    });
                    self.write_string(context, out, &key.to_json_path());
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
                out.push_str("CAST(current_timestamp AT TIME ZONE 'UTC' AS DATE)");
            }
            s if s.eq_ignore_ascii_case("current_timestamp_ms") && args.is_empty() => {
                out.push_str("epoch_ms(current_timestamp)");
            }
            s if s.eq_ignore_ascii_case("unix_timestamp_ms") && args.len() == 1 => {
                out.push_str("epoch_ms(");
                args[0].write_query(self, context, out);
                out.push(')');
            }
            s if s.eq_ignore_ascii_case("transform")
                && args.len() == 2
                && args[1].accept_visitor(&mut IsLambda, self, context, out) =>
            {
                out.push_str("apply(");
                separated_by(
                    out,
                    args,
                    |out, expr| {
                        expr.write_query(self, context, out);
                    },
                    ",",
                );
                out.push(')');
            }
            _ => {
                WriteCall.visit_operand(self, context, out, &Operand::Call(function, args));
            }
        }
    }

    fn expression_binary_op_fragments(
        &self,
        context: &Context,
        op_type: BinaryOpType,
    ) -> (&str, &str, &str, bool, bool) {
        match op_type {
            BinaryOpType::NotGlob => ("NOT (", " GLOB ", ")", false, false),
            _ => GenericSqlWriter.expression_binary_op_fragments(context, op_type),
        }
    }

    fn write_lambda(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        params: &[&str],
        body: &dyn Expression,
    ) {
        out.push_str("lambda ");
        separated_by(
            out,
            params,
            |out, param| {
                self.write_identifier(context, out, param, false);
            },
            ", ",
        );
        out.push_str(": ");
        body.write_query(self, context, out);
    }
}

impl SqlFragmentWriter for DuckDBSqlWriter {}
impl SqlWriter for DuckDBSqlWriter {}
