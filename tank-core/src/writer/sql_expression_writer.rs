use crate::{
    AnyQuery, BinaryOp, BinaryOpType, Case, Expression, ExpressionVisitor, Fragment, Operand,
    Order, Ordered, UnaryOp, UnaryOpType, WriteBinaryOp, WriteCall, possibly_parenthesized,
    separated_by,
    writer::{Context, SqlValueWriter},
};

/// Expression rendering: operands, operators, precedence, and functions.
pub trait SqlExpressionWriter: SqlValueWriter {
    fn write_call(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        function: &str,
        args: &[&dyn Expression],
    ) {
        WriteCall.visit_operand(self.as_dyn(), context, out, &Operand::Call(function, args));
    }

    fn write_lambda(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        params: &[&str],
        body: &dyn Expression,
    ) {
        if let [param] = params {
            self.write_identifier(context, out, param, false);
        } else {
            out.push('(');
            separated_by(
                out,
                params,
                |out, param| {
                    self.write_identifier(context, out, param, false);
                },
                ", ",
            );
            out.push(')');
        }
        out.push_str(" -> ");
        body.write_query(self.as_dyn(), context, out);
    }

    /// Precedence table for unary operators.
    fn expression_unary_op_precedence(&self, value: &UnaryOpType) -> i32 {
        match value {
            UnaryOpType::Negative => 1450,
            UnaryOpType::Not => 250,
        }
    }

    /// Precedence table for binary operators.
    fn expression_binary_op_precedence(&self, value: &BinaryOpType) -> i32 {
        match value {
            BinaryOpType::Assignment => 25,
            BinaryOpType::Or => 100,
            BinaryOpType::And => 200,
            BinaryOpType::Equal => 300,
            BinaryOpType::NotEqual => 300,
            BinaryOpType::Less => 300,
            BinaryOpType::Greater => 300,
            BinaryOpType::LessEqual => 300,
            BinaryOpType::GreaterEqual => 300,
            BinaryOpType::In => 400,
            BinaryOpType::NotIn => 400,
            BinaryOpType::Is => 400,
            BinaryOpType::IsNot => 400,
            BinaryOpType::Like => 400,
            BinaryOpType::NotLike => 400,
            BinaryOpType::Regexp => 400,
            BinaryOpType::NotRegexp => 400,
            BinaryOpType::Glob => 400,
            BinaryOpType::NotGlob => 400,
            BinaryOpType::JsonAccess => 500,
            BinaryOpType::JsonAccessText => 500,
            BinaryOpType::BitwiseOr => 600,
            BinaryOpType::BitwiseAnd => 700,
            BinaryOpType::ShiftLeft => 800,
            BinaryOpType::ShiftRight => 800,
            BinaryOpType::Subtraction => 900,
            BinaryOpType::Addition => 900,
            BinaryOpType::Multiplication => 1000,
            BinaryOpType::Division => 1000,
            BinaryOpType::Remainder => 1000,
            BinaryOpType::Indexing => 1100,
            BinaryOpType::FieldAccess => 1200,
            BinaryOpType::Cast => 1300,
            BinaryOpType::Alias => 1400,
        }
    }

    fn expression_binary_op_fragments(
        &self,
        _context: &Context,
        op_type: BinaryOpType,
    ) -> (&str, &str, &str, bool, bool) {
        match op_type {
            BinaryOpType::FieldAccess => ("", ".", "", false, true),
            BinaryOpType::Indexing => ("", "[", "]", false, true),
            BinaryOpType::JsonAccess => ("", " -> ", "", false, false),
            BinaryOpType::JsonAccessText => ("", " ->> ", "", false, false),
            BinaryOpType::Cast => ("CAST(", " AS ", ")", true, true),
            BinaryOpType::Multiplication => ("", " * ", "", false, false),
            BinaryOpType::Division => ("", " / ", "", false, false),
            BinaryOpType::Remainder => ("", " % ", "", false, false),
            BinaryOpType::Addition => ("", " + ", "", false, false),
            BinaryOpType::Subtraction => ("", " - ", "", false, false),
            BinaryOpType::ShiftLeft => ("", " << ", "", false, false),
            BinaryOpType::ShiftRight => ("", " >> ", "", false, false),
            BinaryOpType::BitwiseAnd => ("", " & ", "", false, false),
            BinaryOpType::BitwiseOr => ("", " | ", "", false, false),
            BinaryOpType::In => ("", " IN ", "", false, false),
            BinaryOpType::NotIn => ("", " NOT IN ", "", false, false),
            BinaryOpType::Is => ("", " IS ", "", false, false),
            BinaryOpType::IsNot => ("", " IS NOT ", "", false, false),
            BinaryOpType::Like => ("", " LIKE ", "", false, false),
            BinaryOpType::NotLike => ("", " NOT LIKE ", "", false, false),
            BinaryOpType::Regexp => ("", " REGEXP ", "", false, false),
            BinaryOpType::NotRegexp => ("", " NOT REGEXP ", "", false, false),
            BinaryOpType::Glob => ("", " GLOB ", "", false, false),
            BinaryOpType::NotGlob => ("", " NOT GLOB ", "", false, false),
            BinaryOpType::Equal => ("", " = ", "", false, false),
            BinaryOpType::NotEqual => ("", " != ", "", false, false),
            BinaryOpType::Less => ("", " < ", "", false, false),
            BinaryOpType::LessEqual => ("", " <= ", "", false, false),
            BinaryOpType::Greater => ("", " > ", "", false, false),
            BinaryOpType::GreaterEqual => ("", " >= ", "", false, false),
            BinaryOpType::And => ("", " AND ", "", false, false),
            BinaryOpType::Or => ("", " OR ", "", false, false),
            BinaryOpType::Alias => ("", " AS ", "", false, false),
            BinaryOpType::Assignment => ("", " = ", "", false, false),
        }
    }

    fn write_operand(&self, context: &mut Context, out: &mut AnyQuery, value: &Operand) {
        match value {
            Operand::Null => self.write_null(context, out),
            Operand::LitBool(v) => self.write_bool(context, out, *v),
            Operand::LitInt(v) => self.write_value_i128(context, out, *v),
            Operand::LitFloat(v) => self.write_value_f64(context, out, *v),
            Operand::LitStr(v) => self.write_string(context, out, v),
            Operand::LitIdent(v) => self.write_identifier(
                context,
                out,
                v,
                context.fragment == Fragment::Aliasing
                    || (context.fragment == Fragment::FieldAccess && context.quote_identifiers),
            ),
            Operand::LitField(v) => {
                let separator = self.separator();
                for (i, part) in v.iter().enumerate() {
                    if i > 0 {
                        out.push_str(separator);
                    }
                    out.push_str(part);
                }
            }
            Operand::LitList(v) => {
                self.write_list(context, out, &mut v.iter().copied(), None, false)
            }
            Operand::LitTuple(v) => self.write_tuple(context, out, &mut v.iter().copied()),
            Operand::Type(v) => self.write_column_type(context, out, v),
            Operand::Variable(v) => self.write_value(context, out, v),
            Operand::Value(v) => self.write_value(context, out, v),
            Operand::Call(f, args) => self.write_call(context, out, f, args),
            Operand::Lambda(params, body) => self.write_lambda(context, out, params, *body),
            Operand::Asterisk => drop(out.push('*')),
            Operand::QuestionMark => self.write_question_mark(context, out),
        };
    }

    fn write_question_mark(&self, context: &mut Context, out: &mut AnyQuery) {
        context.counter += 1;
        out.push('?');
    }

    fn write_unary_op(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &UnaryOp<&dyn Expression>,
    ) {
        match value.op {
            UnaryOpType::Negative => out.push('-'),
            UnaryOpType::Not => out.push_str("NOT "),
        };
        possibly_parenthesized!(
            out,
            value.arg.precedence(self.as_dyn()) <= self.expression_unary_op_precedence(&value.op),
            value.arg.write_query(self.as_dyn(), context, out)
        );
    }

    /// Render binary operator expression handling precedence and parentheses.
    fn write_binary_op(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) {
        WriteBinaryOp.visit_binary_op(self.as_dyn(), context, out, value);
    }

    fn write_cast(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        expr: &dyn Expression,
        ty: &dyn Expression,
    ) {
        out.push_str("CAST(");
        expr.write_query(self.as_dyn(), context, out);
        out.push_str(" AS ");
        let mut casting = context.switch_fragment(Fragment::Casting);
        ty.write_query(self.as_dyn(), &mut casting.current, out);
        out.push(')');
    }

    /// Render a `CASE` expression.
    fn write_case(&self, context: &mut Context, out: &mut AnyQuery, value: &Case) {
        out.push_str("CASE");
        if let Some(v) = value.value {
            out.push(' ');
            v.write_query(self.as_dyn(), context, out);
        }
        for (when, then) in value.when {
            out.push_str(" WHEN ");
            when.write_query(self.as_dyn(), context, out);
            out.push_str(" THEN ");
            then.write_query(self.as_dyn(), context, out);
        }
        if let Some(otherwise) = value.otherwise {
            out.push_str(" ELSE ");
            otherwise.write_query(self.as_dyn(), context, out);
        }
        out.push_str(" END");
    }

    /// Render ordered expression inside ORDER BY.
    fn write_ordered(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Ordered<&dyn Expression>,
    ) {
        value.expression.write_query(self.as_dyn(), context, out);
        if context.fragment == Fragment::SqlSelectOrderBy {
            out.push_str(match value.order {
                Order::ASC => " ASC",
                Order::DESC => " DESC",
            });
        }
    }
}
