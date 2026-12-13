use crate::{
    AnyQuery, BinaryOp, BinaryOpType, Case, ColumnRef, Context, Expression, Fragment,
    GenericSqlWriter, Operand, Order, Ordered, Result, SqlWriter, UnaryOp, UnaryOpType, Value,
    ValueOwned, possibly_parenthesized, separated_by,
};
use anyhow::anyhow;
use std::{borrow::Cow, fmt::Write};

pub trait ExpressionVisitor {
    fn visit_column(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &ColumnRef,
    ) -> bool {
        false
    }
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &Operand,
    ) -> bool {
        false
    }
    fn visit_unary_op(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &UnaryOp<&dyn Expression>,
    ) -> bool {
        false
    }
    fn visit_binary_op(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        false
    }
    fn visit_ordered(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &Ordered<&dyn Expression>,
    ) -> bool {
        false
    }
    fn visit_case(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &Case,
    ) -> bool {
        false
    }
}

#[derive(Default, Debug, Copy, Clone)]
pub struct IsTrue;
impl ExpressionVisitor for IsTrue {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::LitBool(true)
            | Operand::Variable(Value::Boolean(Some(true), ..))
            | Operand::Value(Value::Boolean(Some(true), ..)) => true,
            _ => false,
        }
    }
}

#[derive(Default, Debug, Copy, Clone)]
pub struct IsFalse;
impl ExpressionVisitor for IsFalse {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::LitBool(false)
            | Operand::Variable(Value::Boolean(Some(false), ..))
            | Operand::Value(Value::Boolean(Some(false), ..)) => true,
            _ => false,
        }
    }
}

/// Value of a literal expression, for drivers that store native values instead of SQL text.
#[derive(Default)]
pub struct LiteralValue(Option<ValueOwned>);

impl LiteralValue {
    pub fn new(expression: impl Expression) -> Result<ValueOwned> {
        let mut literal = Self::default();
        expression.accept_visitor(
            &mut literal,
            &GenericSqlWriter,
            &mut Context::empty(),
            &mut AnyQuery::default(),
        );
        literal
            .0
            .ok_or_else(|| anyhow!("Expected a literal value, found a SQL expression"))
    }
}

impl ExpressionVisitor for LiteralValue {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        self.0 = Some(match value {
            Operand::Null => Value::Null,
            Operand::LitBool(v) => Value::Boolean(Some(*v)),
            Operand::LitInt(v) => Value::Int128(Some(Box::new(*v))),
            Operand::LitFloat(v) => Value::Float64(Some(*v)),
            Operand::LitStr(v) => Value::Varchar(Some(Cow::Owned((*v).into()))),
            Operand::Variable(v) => v.clone().into_owned(),
            Operand::Value(v) => (*v).clone().into_owned(),
            _ => return false,
        });
        true
    }

    fn visit_unary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &UnaryOp<&dyn Expression>,
    ) -> bool {
        let mut literal = Self::default();
        if value.op != UnaryOpType::Negative
            || !value.arg.accept_visitor(&mut literal, writer, context, out)
        {
            return false;
        }
        let negated = match literal.0 {
            Some(Value::Int8(Some(v))) => v.checked_neg().map(|n| Value::Int8(Some(n))),
            Some(Value::Int16(Some(v))) => v.checked_neg().map(|n| Value::Int16(Some(n))),
            Some(Value::Int32(Some(v))) => v.checked_neg().map(|n| Value::Int32(Some(n))),
            Some(Value::Int64(Some(v))) => v.checked_neg().map(|n| Value::Int64(Some(n))),
            Some(Value::Int128(Some(v))) => {
                v.checked_neg().map(|n| Value::Int128(Some(Box::new(n))))
            }
            Some(Value::Float32(Some(v))) => Some(Value::Float32(Some(-v))),
            Some(Value::Float64(Some(v))) => Some(Value::Float64(Some(-v))),
            Some(Value::Decimal(Some(v), p, s)) => Some(Value::Decimal(Some(-v), p, s)),
            Some(Value::Interval(Some(v))) => Some(Value::Interval(Some(-v))),
            _ => None,
        };
        if let Some(negated) = negated {
            self.0 = Some(negated);
            true
        } else {
            false
        }
    }
}

#[derive(Default, Debug)]
pub struct IsConstant;
impl ExpressionVisitor for IsConstant {
    fn visit_operand(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::Null
            | Operand::LitBool(..)
            | Operand::LitInt(..)
            | Operand::LitFloat(..)
            | Operand::LitStr(..)
            | Operand::Type(..)
            | Operand::Variable(..)
            | Operand::Value(..) => true,
            Operand::LitList(operands) | Operand::LitTuple(operands) => operands
                .iter()
                .all(|v| v.accept_visitor(&mut IsConstant, writer, context, out)),
            _ => false,
        }
    }
    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        if value.op == BinaryOpType::Alias {
            value.lhs.accept_visitor(self, writer, context, out)
        } else {
            false
        }
    }
}

#[derive(Default, Debug)]
pub struct IsAggregateFunction;
impl ExpressionVisitor for IsAggregateFunction {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::Call(function, ..) => match function {
                s if s.eq_ignore_ascii_case("avg") => true,
                s if s.eq_ignore_ascii_case("count") => true,
                s if s.eq_ignore_ascii_case("max") => true,
                s if s.eq_ignore_ascii_case("min") => true,
                s if s.eq_ignore_ascii_case("sum") => true,
                _ => false,
            },
            _ => false,
        }
    }
    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        if value.op == BinaryOpType::Alias {
            value.lhs.accept_visitor(self, writer, context, out)
        } else {
            false
        }
    }
}

#[derive(Default, Debug)]
pub struct IsAsterisk;
impl ExpressionVisitor for IsAsterisk {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        matches!(value, Operand::Asterisk)
    }
}

#[derive(Default, Debug)]
pub struct IsQuestionMark;
impl ExpressionVisitor for IsQuestionMark {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        matches!(value, Operand::QuestionMark)
    }
}

#[derive(Default, Debug, Copy, Clone)]
pub struct IsLambda;
impl ExpressionVisitor for IsLambda {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        matches!(value, Operand::Lambda(..))
    }
}

#[derive(Default, Debug)]
pub struct IsAlias {
    pub name: String,
}
impl ExpressionVisitor for IsAlias {
    fn visit_binary_op(
        &mut self,
        _writer: &dyn SqlWriter,
        context: &mut Context,
        _out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        if value.op != BinaryOpType::Alias {
            return false;
        }
        self.name = value.rhs.as_identifier(context);
        true
    }
}

#[derive(Default, Debug, Copy, Clone)]
pub struct FindOrder {
    pub order: Order,
}
impl ExpressionVisitor for FindOrder {
    fn visit_column(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &ColumnRef,
    ) -> bool {
        true
    }
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &Operand,
    ) -> bool {
        true
    }
    fn visit_unary_op(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &UnaryOp<&dyn Expression>,
    ) -> bool {
        true
    }
    fn visit_binary_op(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        true
    }
    fn visit_ordered(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Ordered<&dyn Expression>,
    ) -> bool {
        self.order = value.order;
        true
    }
}

/// Renders `IN`/`NOT IN` rhs as SQL tuples `(1,2,3)` (not array literals `[1,2,3]` as they normally would).
#[derive(Default, Debug, Copy, Clone)]
pub struct WriteInList;
impl ExpressionVisitor for WriteInList {
    fn visit_operand(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::LitList(v) | Operand::LitTuple(v) => {
                writer.write_tuple(context, out, &mut v.iter().copied())
            }
            Operand::Variable(Value::Array(Some(v), ..) | Value::List(Some(v), ..))
            | Operand::Value(Value::Array(Some(v), ..) | Value::List(Some(v), ..)) => {
                writer.write_tuple(context, out, &mut v.iter().map(|v| v as _))
            }
            _ => return false,
        }
        true
    }
}

#[derive(Default, Debug, Copy, Clone)]
pub struct IsNull;
impl ExpressionVisitor for IsNull {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::Null => true,
            Operand::Variable(v) => v.is_null(),
            Operand::Value(v) => v.is_null(),
            _ => false,
        }
    }
}

/// Matches a `BinaryOpType::JsonAccess` (`->`) or `BinaryOpType::JsonAccessText` (`->>`) node.
#[derive(Default, Debug, Copy, Clone)]
pub struct IsJsonAccess {
    pub as_text: bool,
}
impl ExpressionVisitor for IsJsonAccess {
    fn visit_binary_op(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        match value.op {
            BinaryOpType::JsonAccess => {
                self.as_text = false;
                true
            }
            BinaryOpType::JsonAccessText => {
                self.as_text = true;
                true
            }
            _ => false,
        }
    }
}

/// Extracts the target `Value` type descriptor from an `Operand::Type` expression.
#[derive(Default, Debug)]
pub struct ExtractType(pub Option<ValueOwned>);
impl ExpressionVisitor for ExtractType {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        if let Operand::Type(v) = value {
            self.0 = Some(v.clone().into_owned());
            true
        } else {
            false
        }
    }
}

/// Static JSON object key or array index extracted from a `->` / `->>` right-hand side.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum JsonKey {
    Str(String),
    Int(i128),
}
impl JsonKey {
    /// Extracts a static key or index from an expression, returning `None` for dynamic expressions.
    pub fn extract(expression: &dyn Expression) -> Option<Self> {
        let mut visitor = ExtractJsonKey(None);
        expression.accept_visitor(
            &mut visitor,
            &GenericSqlWriter,
            &mut Context::empty(),
            &mut AnyQuery::default(),
        );
        visitor.0
    }

    /// True if `key` is an ASCII identifier safe to write unquoted after `.` in a JSONPath.
    pub fn is_simple_ident(key: &str) -> bool {
        !key.is_empty()
            && key
                .bytes()
                .enumerate()
                .all(|(i, b)| b.is_ascii_alphabetic() || b == b'_' || (i > 0 && b.is_ascii_digit()))
    }

    /// Appends this key as a JSONPath step (`.key`, `."escaped"`, or `[index]`) to `out`.
    pub fn append_json_path(&self, out: &mut String) {
        match self {
            Self::Str(key) => {
                out.push('.');
                if Self::is_simple_ident(key) {
                    out.push_str(key);
                } else if let Ok(quoted) = serde_json::to_string(key) {
                    out.push_str(&quoted);
                } else {
                    out.push('"');
                    out.push_str(key);
                    out.push('"');
                }
            }
            Self::Int(index) => {
                let _ = write!(out, "[{index}]");
            }
        }
    }

    /// Renders this single key as a root-anchored JSONPath (`$.key`, `$."escaped"`, or `$[index]`).
    pub fn to_json_path(&self) -> String {
        let mut out = String::from("$");
        self.append_json_path(&mut out);
        out
    }
}

struct ExtractJsonKey(Option<JsonKey>);
impl ExtractJsonKey {
    fn from_value(value: &Value<'_>) -> Option<JsonKey> {
        match value {
            Value::Varchar(Some(v)) => Some(JsonKey::Str(v.to_string())),
            Value::Char(Some(v)) => Some(JsonKey::Str(v.to_string())),
            Value::Int8(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::Int16(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::Int32(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::Int64(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::Int128(Some(v)) => Some(JsonKey::Int(**v)),
            Value::UInt8(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::UInt16(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::UInt32(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::UInt64(Some(v)) => Some(JsonKey::Int((*v).into())),
            Value::UInt128(Some(v)) => i128::try_from(**v).ok().map(JsonKey::Int),
            _ => None,
        }
    }
}
impl ExpressionVisitor for ExtractJsonKey {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        self.0 = match value {
            Operand::LitStr(v) => Some(JsonKey::Str((*v).to_string())),
            Operand::LitInt(v) => Some(JsonKey::Int(*v)),
            Operand::Variable(v) => Self::from_value(v),
            Operand::Value(v) => Self::from_value(v),
            _ => None,
        };
        self.0.is_some()
    }

    fn visit_unary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &UnaryOp<&dyn Expression>,
    ) -> bool {
        if value.op != UnaryOpType::Negative {
            return false;
        }
        let mut inner = ExtractJsonKey(None);
        if value.arg.accept_visitor(&mut inner, writer, context, out)
            && let Some(JsonKey::Int(n)) = inner.0
            && let Some(neg) = n.checked_neg()
        {
            self.0 = Some(JsonKey::Int(neg));
            return true;
        }
        false
    }
}

/// Default renderer for [`BinaryOp`] expressions, handling precedence, parentheses, and fragments.
#[derive(Default, Debug, Copy, Clone)]
pub struct WriteBinaryOp;
impl ExpressionVisitor for WriteBinaryOp {
    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        // Standard SQL does not allow select-list aliases in GROUP BY/ORDER BY.
        if value.op == BinaryOpType::Alias
            && matches!(
                context.fragment,
                Fragment::SqlSelectOrderBy | Fragment::SqlSelectGroupBy
            )
        {
            value.lhs.write_query(writer, context, out);
            return true;
        }
        let (prefix, infix, suffix, lhs_parenthesized, rhs_parenthesized) =
            writer.expression_binary_op_fragments(context, value.op);
        let precedence = writer.expression_binary_op_precedence(&value.op);
        out.push_str(prefix);
        // An assignment target is a bare column name, never table-qualified.
        let qualify_columns = context.qualify_columns;
        if value.op == BinaryOpType::Assignment {
            context.qualify_columns = false;
        }
        possibly_parenthesized!(
            out,
            !lhs_parenthesized && value.lhs.precedence(writer) < precedence,
            value.lhs.write_query(writer, context, out)
        );
        context.qualify_columns = qualify_columns;
        out.push_str(infix);
        let mut switched;
        let context = match value.op {
            BinaryOpType::Cast | BinaryOpType::Alias | BinaryOpType::FieldAccess => {
                switched = context.switch_fragment(match value.op {
                    BinaryOpType::Cast => Fragment::Casting,
                    BinaryOpType::Alias => Fragment::Aliasing,
                    _ => Fragment::FieldAccess,
                });
                &mut switched.current
            }
            _ => context,
        };
        if matches!(value.op, BinaryOpType::In | BinaryOpType::NotIn)
            && value
                .rhs
                .accept_visitor(&mut WriteInList, writer, context, out)
        {
            out.push_str(suffix);
        } else {
            possibly_parenthesized!(
                out,
                !rhs_parenthesized && value.rhs.precedence(writer) <= precedence,
                value.rhs.write_query(writer, context, out)
            );
            out.push_str(suffix);
        }
        true
    }
}

/// Renders 0-based `lhs[rhs]` indexing for SQL dialects whose arrays are 1-based.
///
/// Shifts non-negative integer literals, variables, and dynamic expressions by `+ 1`,
/// while keeping negative indices and string map keys unchanged.
#[derive(Default, Debug, Copy, Clone)]
pub struct WriteOneBasedIndexing;
impl ExpressionVisitor for WriteOneBasedIndexing {
    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        if value.op != BinaryOpType::Indexing {
            return false;
        }
        let precedence = writer.expression_binary_op_precedence(&value.op);
        possibly_parenthesized!(
            out,
            value.lhs.precedence(writer) < precedence,
            value.lhs.write_query(writer, context, out)
        );
        out.push('[');
        match JsonKey::extract(value.rhs) {
            Some(JsonKey::Int(n)) if n >= 0 => {
                writer.write_value_i128(context, out, n.saturating_add(1));
            }
            Some(JsonKey::Int(_)) | Some(JsonKey::Str(_)) => {
                value.rhs.write_query(writer, context, out);
            }
            None => {
                let add_prec = writer.expression_binary_op_precedence(&BinaryOpType::Addition);
                possibly_parenthesized!(
                    out,
                    value.rhs.precedence(writer) < add_prec,
                    value.rhs.write_query(writer, context, out)
                );
                out.push_str(" + 1");
            }
        }
        out.push(']');
        true
    }
}

/// Renders an [`Operand::Call`] for the supported portable functions.
#[derive(Default, Debug, Copy, Clone)]
pub struct WriteCall;

impl WriteCall {
    pub fn check_lambda_call<'a>(
        function: &str,
        args: &[&'a dyn Expression],
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
    ) -> Option<(&'a dyn Expression, &'a dyn Expression)> {
        let [collection, lambda] = args else {
            log::error!(
                "{function} expects 2 arguments (collection, lambda), got {}",
                args.len()
            );
            return None;
        };
        if collection.accept_visitor(&mut IsLambda, writer, context, out) {
            log::error!("{function} expects a collection as its first argument, got a lambda");
            return None;
        }
        if !lambda.accept_visitor(&mut IsLambda, writer, context, out) {
            log::error!("{function} expects a lambda as its second argument");
            return None;
        }
        Some((*collection, *lambda))
    }
}

impl ExpressionVisitor for WriteCall {
    fn visit_operand(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        let Operand::Call(function, args) = value else {
            return false;
        };
        let function = match *function {
            s if s.eq_ignore_ascii_case("abs") => "ABS",
            s if s.eq_ignore_ascii_case("acos") => "ACOS",
            s if s.eq_ignore_ascii_case("asin") => "ASIN",
            s if s.eq_ignore_ascii_case("atan") => "ATAN",
            s if s.eq_ignore_ascii_case("atan2") => "ATAN2",
            s if s.eq_ignore_ascii_case("avg") => "AVG",
            s if s.eq_ignore_ascii_case("ceil") => "CEIL",
            s if s.eq_ignore_ascii_case("coalesce") => "COALESCE",
            s if s.eq_ignore_ascii_case("concat") => "CONCAT",
            s if s.eq_ignore_ascii_case("cos") => "COS",
            s if s.eq_ignore_ascii_case("count") => "COUNT",
            s if s.eq_ignore_ascii_case("current_date") && args.is_empty() => {
                out.push_str("CURRENT_DATE");
                return true;
            }
            s if s.eq_ignore_ascii_case("current_timestamp") && args.is_empty() => {
                out.push_str("CURRENT_TIMESTAMP");
                return true;
            }
            s if s.eq_ignore_ascii_case("current_timestamp_ms") && args.is_empty() => "NOW",
            s if s.eq_ignore_ascii_case("day") && args.len() == 1 => "DAY",
            s if s.eq_ignore_ascii_case("exp") => "EXP",
            s if s.eq_ignore_ascii_case("filter") => {
                if Self::check_lambda_call("FILTER", args, writer, context, out).is_none() {
                    return false;
                }
                "FILTER"
            }
            s if s.eq_ignore_ascii_case("floor") => "FLOOR",
            s if s.eq_ignore_ascii_case("hour") && args.len() == 1 => "HOUR",
            s if s.eq_ignore_ascii_case("length") => "LENGTH",
            s if s.eq_ignore_ascii_case("log") => "LN",
            s if s.eq_ignore_ascii_case("log10") => "LOG10",
            s if s.eq_ignore_ascii_case("lower") => "LOWER",
            s if s.eq_ignore_ascii_case("ltrim") => "LTRIM",
            s if s.eq_ignore_ascii_case("max") => "MAX",
            s if s.eq_ignore_ascii_case("min") => "MIN",
            s if s.eq_ignore_ascii_case("minute") && args.len() == 1 => "MINUTE",
            s if s.eq_ignore_ascii_case("month") && args.len() == 1 => "MONTH",
            s if s.eq_ignore_ascii_case("nullif") => "NULLIF",
            s if s.eq_ignore_ascii_case("pow") => "POW",
            s if s.eq_ignore_ascii_case("replace") => "REPLACE",
            s if s.eq_ignore_ascii_case("round") => "ROUND",
            s if s.eq_ignore_ascii_case("rtrim") => "RTRIM",
            s if s.eq_ignore_ascii_case("second") && args.len() == 1 => "SECOND",
            s if s.eq_ignore_ascii_case("sin") => "SIN",
            s if s.eq_ignore_ascii_case("sqrt") => "SQRT",
            s if s.eq_ignore_ascii_case("sum") => "SUM",
            s if s.eq_ignore_ascii_case("tan") => "TAN",
            s if s.eq_ignore_ascii_case("transform") => {
                if Self::check_lambda_call("TRANSFORM", args, writer, context, out).is_none() {
                    return false;
                }
                "TRANSFORM"
            }
            s if s.eq_ignore_ascii_case("trim") => "TRIM",
            s if s.eq_ignore_ascii_case("unix_timestamp_ms") && args.len() == 1 => {
                "UNIX_TIMESTAMP_MS"
            }
            s if s.eq_ignore_ascii_case("upper") => "UPPER",
            s if s.eq_ignore_ascii_case("year") && args.len() == 1 => "YEAR",
            other => {
                log::error!("Unknown function: {other}");
                return false;
            }
        };
        out.push_str(function);
        out.push('(');
        separated_by(
            out,
            *args,
            |out, expr| {
                expr.write_query(writer, context, out);
            },
            ",",
        );
        out.push(')');
        true
    }
}
