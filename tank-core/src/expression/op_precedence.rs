use crate::{AsValue, Expression, FixedDecimal, UnaryOpType, Value, writer::SqlWriter};
use std::{borrow::Cow, sync::Arc};
use time::UtcDateTime;

/// Provides numeric precedence for expressions allowing sql writers to insert parentheses.
pub trait OpPrecedence {
    /// Writers parenthesize when child precedence <= operator precedence.
    fn precedence(&self, writer: &dyn SqlWriter) -> i32;
}

impl<T: OpPrecedence> OpPrecedence for &T {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        (*self).precedence(writer)
    }
}

impl OpPrecedence for &dyn Expression {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        (*self).precedence(writer)
    }
}

impl OpPrecedence for bool {
    fn precedence(&self, _writer: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl<const W: u8, const S: u8> OpPrecedence for FixedDecimal<W, S> {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        if self.0.is_sign_negative() {
            writer.expression_unary_op_precedence(&UnaryOpType::Negative)
        } else {
            1_000_000
        }
    }
}

impl OpPrecedence for &'_ str {
    fn precedence(&self, _writer: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl OpPrecedence for String {
    fn precedence(&self, _: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl OpPrecedence for Cow<'_, str> {
    fn precedence(&self, _: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl OpPrecedence for Box<[u8]> {
    fn precedence(&self, _: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl OpPrecedence for Value<'_> {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        let is_negative = match self {
            Self::Int8(Some(v)) => *v < 0,
            Self::Int16(Some(v)) => *v < 0,
            Self::Int32(Some(v)) => *v < 0,
            Self::Int64(Some(v)) => *v < 0,
            Self::Int128(Some(v)) => **v < 0,
            Self::Float32(Some(v)) => v.is_sign_negative() && !v.is_nan(),
            Self::Float64(Some(v)) => v.is_sign_negative() && !v.is_nan(),
            Self::Decimal(Some(v), ..) => v.is_sign_negative(),
            _ => false,
        };
        if is_negative {
            writer.expression_unary_op_precedence(&UnaryOpType::Negative)
        } else {
            1_000_000
        }
    }
}

impl OpPrecedence for Cow<'_, Value<'_>> {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        self.as_ref().precedence(writer)
    }
}

impl OpPrecedence for serde_json::Value {
    fn precedence(&self, _: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl OpPrecedence for UtcDateTime {
    fn precedence(&self, _: &dyn SqlWriter) -> i32 {
        1_000_000
    }
}

impl<T: AsValue + Expression> OpPrecedence for Option<T> {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        match self {
            Some(v) => v.precedence(writer),
            None => 1_000_000,
        }
    }
}

impl<T: Expression + ?Sized> OpPrecedence for Box<T> {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        (**self).precedence(writer)
    }
}

impl<T: Expression + ?Sized> OpPrecedence for Arc<T> {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        (**self).precedence(writer)
    }
}
