use std::fmt::Write;
use tank_core::{
    AnyQuery, BinaryOp, BinaryOpType, Context, Expression, ExpressionVisitor, JsonKey, SqlWriter,
};

#[derive(Default)]
pub(crate) struct WriteJsonChain(pub(crate) Vec<JsonPathStep>);

impl WriteJsonChain {
    pub(crate) fn append_step(key: &JsonKey, out: &mut String) {
        match key {
            JsonKey::Int(n) if *n < 0 => {
                if *n == -1 {
                    out.push_str("[last]");
                } else {
                    let _ = write!(out, "[last-{}]", n.unsigned_abs() - 1);
                }
            }
            other => other.append_json_path(out),
        }
    }
}

impl ExpressionVisitor for WriteJsonChain {
    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        if !matches!(
            value.op,
            BinaryOpType::Indexing | BinaryOpType::JsonAccess | BinaryOpType::JsonAccessText
        ) {
            return false;
        }
        if !value.lhs.accept_visitor(self, writer, context, out) {
            value.lhs.write_query(writer, context, out);
        }
        let step = if let Some(key) = JsonKey::extract(value.rhs) {
            JsonPathStep::Static(key)
        } else {
            let mut buf = AnyQuery::with_capacity(16);
            value.rhs.write_query(writer, context, &mut buf);
            let sql = buf.as_str().into_owned();
            if value.op == BinaryOpType::Indexing {
                JsonPathStep::DynamicIndex(sql)
            } else {
                JsonPathStep::DynamicKey(sql)
            }
        };
        self.0.push(step);
        true
    }
}

pub(crate) enum JsonPathStep {
    Static(JsonKey),
    DynamicKey(String),
    DynamicIndex(String),
}
