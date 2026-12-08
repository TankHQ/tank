use crate::{
    AnyQuery, Context, Expression, ExpressionVisitor, OpPrecedence, SqlWriter, Value, ValueOwned,
};
use std::{fmt, sync::Arc};

#[derive(Default, Clone)]
pub enum DefaultValueType {
    #[default]
    None,
    Value(ValueOwned),
    Expression(Arc<dyn Expression + Send + Sync>),
}

impl DefaultValueType {
    /// Wraps an expression as a column default.
    pub fn from_expr(expr: impl Expression + Send + Sync + 'static) -> Self {
        Self::Expression(Arc::new(expr))
    }

    pub const fn is_set(&self) -> bool {
        matches!(
            self,
            DefaultValueType::Value(..) | DefaultValueType::Expression(..)
        )
    }
}

impl Expression for DefaultValueType {
    fn write_query(&self, writer: &dyn SqlWriter, context: &mut Context, out: &mut AnyQuery) {
        match self {
            DefaultValueType::None => ().write_query(writer, context, out),
            DefaultValueType::Value(v) => v.write_query(writer, context, out),
            DefaultValueType::Expression(v) => v.write_query(writer, context, out),
        }
    }

    fn accept_visitor(
        &self,
        matcher: &mut dyn ExpressionVisitor,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
    ) -> bool {
        match self {
            DefaultValueType::None => ().accept_visitor(matcher, writer, context, out),
            DefaultValueType::Value(v) => v.accept_visitor(matcher, writer, context, out),
            DefaultValueType::Expression(v) => v.accept_visitor(matcher, writer, context, out),
        }
    }
}

impl OpPrecedence for DefaultValueType {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        match self {
            DefaultValueType::None => ().precedence(writer),
            DefaultValueType::Value(v) => v.precedence(writer),
            DefaultValueType::Expression(v) => v.as_ref().precedence(writer),
        }
    }
}

impl fmt::Debug for DefaultValueType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::None => f.write_str("None"),
            Self::Value(v) => f.debug_tuple("Value").field(v).finish(),
            Self::Expression(_) => f.debug_tuple("Expression").field(&"..").finish(),
        }
    }
}

impl<'a> From<Value<'a>> for DefaultValueType {
    fn from(value: Value<'a>) -> Self {
        Self::Value(value.into_owned())
    }
}

impl From<bool> for DefaultValueType {
    fn from(value: bool) -> Self {
        Self::Value(Value::Boolean(Some(value)))
    }
}

impl From<&'static str> for DefaultValueType {
    fn from(value: &'static str) -> Self {
        Self::Value(Value::Varchar(Some(value.into())))
    }
}

impl From<String> for DefaultValueType {
    fn from(value: String) -> Self {
        Self::Value(Value::Varchar(Some(value.into())))
    }
}

impl From<i64> for DefaultValueType {
    fn from(value: i64) -> Self {
        Self::Value(Value::Int64(Some(value)))
    }
}

impl From<f64> for DefaultValueType {
    fn from(value: f64) -> Self {
        Self::Value(Value::Float64(Some(value)))
    }
}

impl From<char> for DefaultValueType {
    fn from(value: char) -> Self {
        Self::Value(Value::Char(Some(value)))
    }
}
