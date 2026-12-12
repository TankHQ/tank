use crate::{
    AnyQuery, Dataset, Expression, ExpressionVisitor, OpPrecedence, TableRef, UnaryOpType, Value,
    writer::{Context, SqlWriter},
};
use std::fmt;

#[derive(Clone)]
pub enum Operand<'a> {
    Null,
    LitBool(bool),
    LitInt(i128),
    LitFloat(f64),
    LitStr(&'a str),
    LitIdent(&'a str),
    LitField(&'a [&'a str]),
    LitList(&'a [&'a dyn Expression]),
    LitTuple(&'a [&'a dyn Expression]),
    Type(Value<'a>),
    Variable(Value<'a>),
    Value(&'a Value<'a>),
    Call(&'a str, &'a [&'a dyn Expression]),
    Lambda(&'a [&'a str], &'a dyn Expression),
    Asterisk,
    QuestionMark,
}

impl Expression for Operand<'_> {
    fn write_query(&self, writer: &dyn SqlWriter, context: &mut Context, out: &mut AnyQuery) {
        writer.write_operand(context, out, self)
    }

    fn accept_visitor(
        &self,
        matcher: &mut dyn ExpressionVisitor,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
    ) -> bool {
        matcher.visit_operand(writer, context, out, self)
    }
}

impl OpPrecedence for Operand<'_> {
    fn precedence(&self, writer: &dyn SqlWriter) -> i32 {
        match self {
            // Below BinaryOpType::Or so outer operators parenthesize lambdas, while calls stay bare.
            Self::Lambda(..) => 50,
            // Negative numbers start with `-`, so unary negation of negative must prevent `--` (a SQL line comment).
            Self::LitInt(v) if *v < 0 => {
                writer.expression_unary_op_precedence(&UnaryOpType::Negative)
            }
            Self::LitFloat(v) if v.is_sign_negative() && !v.is_nan() => {
                writer.expression_unary_op_precedence(&UnaryOpType::Negative)
            }
            Self::Variable(v) | &Self::Value(v) => v.precedence(writer),
            _ => 1_000_000,
        }
    }
}

impl Dataset for Operand<'_> {
    fn qualified_columns(&self) -> bool {
        false
    }

    fn write_table_name(&self, writer: &dyn SqlWriter, context: &mut Context, out: &mut AnyQuery) {
        self.write_query(writer, context, out);
    }

    fn table_ref(&self) -> TableRef {
        TableRef::default()
    }
}

impl fmt::Debug for Operand<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Null => f.write_str("Null"),
            Self::LitBool(v) => f.debug_tuple("LitBool").field(v).finish(),
            Self::LitInt(v) => f.debug_tuple("LitInt").field(v).finish(),
            Self::LitFloat(v) => f.debug_tuple("LitFloat").field(v).finish(),
            Self::LitStr(v) => f.debug_tuple("LitStr").field(v).finish(),
            Self::LitIdent(v) => f.debug_tuple("LitIdent").field(v).finish(),
            Self::LitField(v) => f.debug_tuple("LitField").field(v).finish(),
            Self::LitList(v) => f.debug_tuple("LitList").field(&v.len()).finish(),
            Self::LitTuple(v) => f.debug_tuple("LitTuple").field(&v.len()).finish(),
            Self::Type(v) => f.debug_tuple("Type").field(v).finish(),
            Self::Variable(v) => f.debug_tuple("Variable").field(v).finish(),
            Self::Value(v) => f.debug_tuple("Value").field(v).finish(),
            Self::Call(name, _) => f.debug_tuple("Call").field(name).field(&"..").finish(),
            Self::Lambda(params, _) => f.debug_tuple("Lambda").field(params).field(&"..").finish(),
            Self::Asterisk => f.write_str("Asterisk"),
            Self::QuestionMark => f.write_str("QuestionMark"),
        }
    }
}

impl PartialEq for Operand<'_> {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::LitBool(l), Self::LitBool(r)) => l == r,
            (Self::LitFloat(l), Self::LitFloat(r)) => l == r,
            (Self::LitIdent(l), Self::LitIdent(r)) => l == r,
            (Self::LitField(l), Self::LitField(r)) => l == r,
            (Self::LitInt(l), Self::LitInt(r)) => l == r,
            (Self::LitStr(l), Self::LitStr(r)) => l == r,
            (Self::Type(l), Self::Type(r)) => l.same_type(r),
            (Self::Variable(l), Self::Variable(r)) => l == r,
            (Self::Asterisk, Self::Asterisk) => true,
            (Self::QuestionMark, Self::QuestionMark) => true,
            _ => false,
        }
    }
}
