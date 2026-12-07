use tank_core::{
    AnyQuery, BinaryOp, BinaryOpType, Context, Expression, ExpressionVisitor, JsonKey, SqlWriter,
};

#[derive(Default)]
pub(crate) struct WriteJsonChain;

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
            BinaryOpType::JsonAccess | BinaryOpType::JsonAccessText
        ) {
            return false;
        }
        if !value.lhs.accept_visitor(self, writer, context, out) {
            value.lhs.write_query(writer, context, out);
        }
        out.push_str(", ");
        if let Some(JsonKey::Int(n)) = JsonKey::extract(value.rhs) {
            // ClickHouse JSONExtract array indices are 1-based for non-negative values
            writer.write_value_i128(context, out, if n >= 0 { n.saturating_add(1) } else { n });
        } else {
            value.rhs.write_query(writer, context, out);
        }
        true
    }
}
