use crate::{MongoDBDriver, MongoDBPrepared, MongoDBSqlWriter, glob_to_regex, like_to_regex};
use mongodb::bson::{Bson, Document, Regex, doc};
use std::{borrow::Cow, iter, mem, sync::Arc};
use tank_core::{
    AnyQuery, AsValue, BinaryOp, BinaryOpType, Case, ColumnRef, Context, Expression,
    ExpressionVisitor, IsConstant, IsFalse, IsJsonAccess, IsNull, IsTrue, JsonKey, Operand,
    Ordered, SqlWriter, UnaryOp, UnaryOpType, Value, ValueOwned,
};

pub type AggregateAliases = Arc<Vec<(Bson, String)>>;

#[derive(Default, PartialEq, Eq, Debug)]
pub enum FieldType {
    #[default]
    None,
    Identifier(String),
    Column(ColumnRef),
}

#[derive(Default, Debug)]
pub struct IsField<'a> {
    pub field: FieldType,
    pub known_columns: Arc<Vec<&'a String>>,
    pub aggregate_aliases: AggregateAliases,
    pub allow_nested: bool,
}
impl IsField<'_> {
    fn into_field_path(self, context: &mut Context) -> Option<String> {
        match self.field {
            FieldType::None => None,
            FieldType::Identifier(v) => Some(v),
            FieldType::Column(mut v) => {
                if !context.table_ref.is_empty() {
                    v.schema = "".into();
                }
                Some(v.as_identifier(context))
            }
        }
    }

    fn resolve_expression(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        value: &dyn Expression,
    ) -> bool {
        if self.known_columns.is_empty() && self.aggregate_aliases.is_empty() {
            return false;
        }
        let mut probe_ctx = context.clone();
        let identifier = value.as_identifier(&mut probe_ctx.switch_table("".into()).current);
        if self.known_columns.contains(&&identifier) {
            self.field = FieldType::Identifier(identifier);
            return true;
        }
        if !self.aggregate_aliases.is_empty() {
            let mut probe_ctx = context.clone();
            let mut query = MongoDBSqlWriter::make_prepared();
            value.write_query(
                writer,
                &mut probe_ctx.switch_table("".into()).current,
                &mut query,
            );
            if let Some(bson) = query
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
                && let Some((_, alias)) = self.aggregate_aliases.iter().find(|(b, _)| b == &bson)
            {
                self.field = FieldType::Identifier(alias.clone());
                return true;
            }
        }
        false
    }
}
impl ExpressionVisitor for IsField<'_> {
    fn visit_column(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &ColumnRef,
    ) -> bool {
        self.field = FieldType::Column(value.clone());
        true
    }
    fn visit_operand(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::LitIdent(v) => {
                if self.known_columns.iter().any(|k| k.as_str() == *v) {
                    self.field = FieldType::Identifier(v.to_string());
                } else {
                    self.field = FieldType::Column(ColumnRef {
                        name: Cow::Owned(v.to_string()),
                        table: "".into(),
                        schema: "".into(),
                    });
                }
                true
            }
            Operand::LitField(v) => {
                let mut it = v.iter().rev().copied();
                let name = it.next().unwrap_or("");
                let table = it.next().unwrap_or("");
                let schema = it.next().unwrap_or("");
                if table.is_empty()
                    && schema.is_empty()
                    && self.known_columns.iter().any(|k| k.as_str() == name)
                {
                    self.field = FieldType::Identifier(name.to_string());
                } else {
                    self.field = FieldType::Column(ColumnRef {
                        name: name.to_string().into(),
                        table: table.to_string().into(),
                        schema: schema.to_string().into(),
                    });
                }
                true
            }
            _ => self.resolve_expression(writer, context, value),
        }
    }
    fn visit_unary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        _out: &mut AnyQuery,
        value: &UnaryOp<&dyn Expression>,
    ) -> bool {
        self.resolve_expression(writer, context, value)
    }
    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        if self.allow_nested {
            match value.op {
                BinaryOpType::FieldAccess => {
                    let mut base = IsField {
                        known_columns: self.known_columns.clone(),
                        aggregate_aliases: self.aggregate_aliases.clone(),
                        allow_nested: true,
                        ..Default::default()
                    };
                    if value.lhs.accept_visitor(&mut base, writer, context, out)
                        && let Some(mut path) = base.into_field_path(context)
                    {
                        let field = value.rhs.as_identifier(&mut Context::empty());
                        if !field.is_empty() && !field.contains('.') && !field.starts_with('$') {
                            path.push('.');
                            path.push_str(&field);
                            self.field = FieldType::Identifier(path);
                            return true;
                        }
                    }
                    return false;
                }
                BinaryOpType::Indexing
                | BinaryOpType::JsonAccess
                | BinaryOpType::JsonAccessText => {
                    let mut base = IsField {
                        known_columns: self.known_columns.clone(),
                        aggregate_aliases: self.aggregate_aliases.clone(),
                        allow_nested: true,
                        ..Default::default()
                    };
                    if value.lhs.accept_visitor(&mut base, writer, context, out)
                        && let Some(mut path) = base.into_field_path(context)
                        && let Some(JsonKey::Str(key)) = JsonKey::extract(value.rhs)
                        && !key.is_empty()
                        && !key.contains('.')
                        && !key.starts_with('$')
                    {
                        path.push('.');
                        path.push_str(&key);
                        self.field = FieldType::Identifier(path);
                        return true;
                    }
                    return false;
                }
                _ => {}
            }
        }
        self.resolve_expression(writer, context, value)
    }
    fn visit_case(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        _out: &mut AnyQuery,
        value: &Case,
    ) -> bool {
        self.resolve_expression(writer, context, value)
    }
    fn visit_ordered(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Ordered<&dyn Expression>,
    ) -> bool {
        value.expression.accept_visitor(self, writer, context, out)
    }
}

#[derive(Default, Debug)]
pub struct WriteMatchExpression<'a> {
    pub started: bool,
    pub known_columns: Arc<Vec<&'a String>>,
    pub aggregate_aliases: AggregateAliases,
}
impl WriteMatchExpression<'_> {
    pub fn new() -> Self {
        WriteMatchExpression::default()
    }
    pub fn make_unmatchable() -> Document {
        doc! {
            "_id": { "$exists": false }
        }
    }
}
impl ExpressionVisitor for WriteMatchExpression<'_> {
    fn visit_column(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &ColumnRef,
    ) -> bool {
        value.write_query(writer, context, out);
        false
    }

    fn visit_operand(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        let top = !self.started;
        self.started = true;
        let mut is_expr = false;
        let value = 'wrote: {
            if top {
                let is_false = value.accept_visitor(&mut IsFalse, writer, context, out);
                let is_true = value.accept_visitor(&mut IsTrue, writer, context, out);
                if is_false || is_true {
                    break 'wrote Some(if is_true {
                        Bson::Document(Default::default())
                    } else {
                        Self::make_unmatchable().into()
                    });
                }
            }
            if matches!(
                value,
                Operand::LitIdent(..)
                    | Operand::LitField(..)
                    | Operand::Call(..)
                    | Operand::Asterisk
                    | Operand::QuestionMark
            ) {
                is_expr = true;
            }
            value.write_query(writer, context, out);
            None
        };
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in WriteMatchExpression::visit_operand");
            return false;
        };
        if let Some(value) = value {
            *target = value;
        }
        if top && is_expr {
            *target = doc! { "$expr": &*target }.into();
        }
        is_expr
    }

    fn visit_unary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &UnaryOp<&dyn Expression>,
    ) -> bool {
        let top = !self.started;
        if top && value.op == UnaryOpType::Not {
            let mut handled = false;
            {
                let mut rewriter = NotRewriter {
                    parent: self,
                    handled: &mut handled,
                };
                value
                    .arg
                    .accept_visitor(&mut rewriter, writer, context, out);
            }
            if handled {
                self.started = true;
                return false;
            }
        }
        self.started = true;
        let mut negate_number = NegateNumber::default();
        let is_expr = !(value.op == UnaryOpType::Negative
            && value
                .arg
                .accept_visitor(&mut negate_number, writer, context, out));
        value.write_query(writer, context, out);
        if top && is_expr {
            let Some(target) = out
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
            else {
                log::error!("Failed to get the bson in WriteMatchExpression::visit_operand");
                return false;
            };
            *target = doc! { "$expr": &*target }.into();
        }
        is_expr
    }

    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        let top = !self.started;
        self.started = true;
        let is_expr;
        'wrote: {
            if let Some(root) = match value.op {
                BinaryOpType::And => Some("$and"),
                BinaryOpType::Or => Some("$or"),
                _ => None,
            } {
                let mut args = Vec::new();
                let mut arg_is_expr = Vec::new();
                let mut all_expr = true;
                for side in [value.lhs, value.rhs] {
                    let mut query = MongoDBSqlWriter::make_prepared();
                    let expr_arg = side.accept_visitor(self, writer, context, &mut query);
                    all_expr = all_expr && expr_arg;
                    let Some(mut bson) = query
                        .as_prepared::<MongoDBDriver>()
                        .and_then(MongoDBPrepared::current_bson)
                        .map(mem::take)
                    else {
                        log::error!(
                            "Failed to get the bson in WriteMatchExpression::visit_binary_op"
                        );
                        return false;
                    };
                    if let Some(doc) = bson.as_document_mut()
                        && doc.keys().eq([root])
                        && let Ok(v) = doc.get_array_mut(root)
                    {
                        arg_is_expr.extend(iter::repeat(expr_arg).take(v.len()));
                        args.append(v);
                    } else {
                        arg_is_expr.push(expr_arg);
                        args.push(bson);
                    }
                }
                if all_expr {
                    is_expr = true;
                } else {
                    for (i, _) in arg_is_expr.iter().enumerate().filter(|(_, v)| **v) {
                        if let Some(arg) = args.get_mut(i) {
                            *arg = doc! { "$expr": mem::take(arg) }.into();
                        } else {
                            log::error!(
                                "Argument {i} is flagged as an expression but is out of bounds"
                            );
                        }
                    }
                    is_expr = false;
                }
                let Some(target) = out
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                else {
                    log::error!("Failed to get the bson in WriteMatchExpression::visit_binary_op");
                    return false;
                };
                *target = doc! { root: Bson::Array(args) }.into();
                break 'wrote;
            }
            if matches!(value.op, BinaryOpType::Is | BinaryOpType::IsNot) {
                let mut l_json = IsJsonAccess::default();
                let mut r_json = IsJsonAccess::default();
                let l_is_json = value.lhs.accept_visitor(&mut l_json, writer, context, out);
                let r_is_json = value.rhs.accept_visitor(&mut r_json, writer, context, out);
                let l_null = value.lhs.accept_visitor(&mut IsNull, writer, context, out);
                let r_null = value.rhs.accept_visitor(&mut IsNull, writer, context, out);
                let json_null = if l_is_json && r_null {
                    Some((value.lhs, l_json.as_text))
                } else if r_is_json && l_null {
                    Some((value.rhs, r_json.as_text))
                } else {
                    None
                };
                if let Some((json_expr, as_text)) = json_null {
                    let is_not = value.op == BinaryOpType::IsNot;
                    let mut field = IsField {
                        known_columns: self.known_columns.clone(),
                        aggregate_aliases: self.aggregate_aliases.clone(),
                        allow_nested: true,
                        ..Default::default()
                    };
                    let matched_field = json_expr.accept_visitor(&mut field, writer, context, out);
                    let Some(target) = out
                        .as_prepared::<MongoDBDriver>()
                        .and_then(MongoDBPrepared::current_bson)
                    else {
                        log::error!(
                            "Failed to get the bson in WriteMatchExpression::visit_binary_op"
                        );
                        return false;
                    };
                    if !as_text {
                        // `->` compared to NULL tests key existence, treating JSON `null` as present.
                        if matched_field && let Some(path) = field.into_field_path(context) {
                            *target = doc! { path: { "$exists": is_not } }.into();
                            is_expr = false;
                            break 'wrote;
                        }
                        let mut rendered = MongoDBSqlWriter::make_prepared();
                        json_expr.write_query(writer, context, &mut rendered);
                        if let Some(expr_bson) = rendered
                            .as_prepared::<MongoDBDriver>()
                            .and_then(MongoDBPrepared::current_bson)
                            .map(mem::take)
                        {
                            let op = if is_not { "$ne" } else { "$eq" };
                            *target = doc! { op: [{ "$type": expr_bson }, "missing"] }.into();
                            is_expr = true;
                            break 'wrote;
                        }
                    } else if !matched_field {
                        // In `$expr`, missing != null, so coalesce with `$ifNull` to match SQL `->>`.
                        let mut rendered = MongoDBSqlWriter::make_prepared();
                        json_expr.write_query(writer, context, &mut rendered);
                        if let Some(expr_bson) = rendered
                            .as_prepared::<MongoDBDriver>()
                            .and_then(MongoDBPrepared::current_bson)
                            .map(mem::take)
                        {
                            let op = if is_not { "$ne" } else { "$eq" };
                            *target =
                                doc! { op: [{ "$ifNull": [expr_bson, Bson::Null] }, Bson::Null] }
                                    .into();
                            is_expr = true;
                            break 'wrote;
                        }
                    }
                }
            }
            if matches!(
                value.op,
                BinaryOpType::In
                    | BinaryOpType::NotIn
                    | BinaryOpType::Is
                    | BinaryOpType::IsNot
                    | BinaryOpType::Equal
                    | BinaryOpType::NotEqual
                    | BinaryOpType::Like
                    | BinaryOpType::NotLike
                    | BinaryOpType::Regexp
                    | BinaryOpType::NotRegexp
                    | BinaryOpType::Glob
                    | BinaryOpType::NotGlob
                    | BinaryOpType::Less
                    | BinaryOpType::Greater
                    | BinaryOpType::LessEqual
                    | BinaryOpType::GreaterEqual
            ) {
                let mut l_column = IsField {
                    known_columns: self.known_columns.clone(),
                    aggregate_aliases: self.aggregate_aliases.clone(),
                    allow_nested: true,
                    ..Default::default()
                };
                let mut r_column = IsField {
                    known_columns: self.known_columns.clone(),
                    aggregate_aliases: self.aggregate_aliases.clone(),
                    allow_nested: true,
                    ..Default::default()
                };
                let l_constant = value
                    .lhs
                    .accept_visitor(&mut IsConstant, writer, context, out);
                let r_constant = value
                    .rhs
                    .accept_visitor(&mut IsConstant, writer, context, out);
                if (value
                    .lhs
                    .accept_visitor(&mut l_column, writer, context, out)
                    && r_constant)
                    != (value
                        .rhs
                        .accept_visitor(&mut r_column, writer, context, out)
                        && l_constant)
                {
                    let (field, value, op) = if l_column.field != FieldType::None {
                        (l_column, value.rhs, value.op)
                    } else if r_column.field != FieldType::None {
                        (
                            r_column,
                            value.lhs,
                            match value.op {
                                BinaryOpType::Less => BinaryOpType::Greater,
                                BinaryOpType::Greater => BinaryOpType::Less,
                                BinaryOpType::LessEqual => BinaryOpType::GreaterEqual,
                                BinaryOpType::GreaterEqual => BinaryOpType::LessEqual,
                                v => v,
                            },
                        )
                    } else {
                        log::error!(
                            "Unexpected error, the matcher conditions succeeded but the field was not found"
                        );
                        return false;
                    };
                    let Some(target) = out
                        .as_prepared::<MongoDBDriver>()
                        .and_then(MongoDBPrepared::current_bson)
                    else {
                        log::error!(
                            "Failed to get the bson in WriteMatchExpression::visit_binary_op"
                        );
                        return false;
                    };
                    let field = match field.field {
                        FieldType::None => {
                            log::error!("Unexpected FieldType::None in WriteMatchExpression");
                            return false;
                        }
                        FieldType::Identifier(v) => v,
                        FieldType::Column(mut v) => {
                            if !context.table_ref.is_empty() {
                                v.schema = "".into();
                            }
                            v.as_identifier(context)
                        }
                    };
                    let mut query: AnyQuery = MongoDBSqlWriter::make_prepared();
                    value.write_query(writer, context, &mut query);
                    let Some(val_bson) = query
                        .as_prepared::<MongoDBDriver>()
                        .and_then(MongoDBPrepared::current_bson)
                        .map(mem::take)
                    else {
                        log::error!(
                            "Unexpected error, for some reason the rendered value does not have a current bson"
                        );
                        return false;
                    };
                    let val_bson = if op == BinaryOpType::Equal {
                        val_bson
                    } else if matches!(
                        op,
                        BinaryOpType::Like
                            | BinaryOpType::NotLike
                            | BinaryOpType::Regexp
                            | BinaryOpType::NotRegexp
                            | BinaryOpType::Glob
                            | BinaryOpType::NotGlob
                    ) {
                        let mut pattern = val_bson;
                        if matches!(
                            op,
                            BinaryOpType::Like
                                | BinaryOpType::NotLike
                                | BinaryOpType::Glob
                                | BinaryOpType::NotGlob
                        ) {
                            pattern = if let Bson::String(p) = pattern {
                                let regex =
                                    if matches!(op, BinaryOpType::Glob | BinaryOpType::NotGlob) {
                                        glob_to_regex(&p)
                                    } else {
                                        like_to_regex(&p)
                                    };
                                Bson::RegularExpression(Regex {
                                    pattern: regex,
                                    options: Default::default(),
                                })
                            } else {
                                log::error!(
                                    "MongoDB can handle LIKE/GLOB operations but only if the pattern is a string literal (to transform it in $regex)"
                                );
                                return false;
                            };
                        }
                        if matches!(
                            op,
                            BinaryOpType::NotLike | BinaryOpType::NotRegexp | BinaryOpType::NotGlob
                        ) {
                            doc! { "$not": { "$regex": pattern }, "$ne": Bson::Null }.into()
                        } else {
                            doc! { "$regex": pattern }.into()
                        }
                    } else {
                        let op_key = MongoDBSqlWriter::expression_binary_op_key(op).to_string();
                        doc! { op_key: val_bson }.into()
                    };
                    *target = doc! { field: val_bson }.into();
                    is_expr = false;
                    break 'wrote;
                }
            }
            writer.write_binary_op(context, out, value);
            is_expr = true;
        }
        if top && is_expr {
            let Some(target) = out
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
            else {
                log::error!("Failed to get the bson in WriteMatchExpression::visit_operand");
                return false;
            };
            *target = doc! { "$expr": &*target }.into();
        }
        is_expr
    }

    fn visit_ordered(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Ordered<&dyn Expression>,
    ) -> bool {
        value.write_query(writer, context, out);
        true
    }

    fn visit_case(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Case,
    ) -> bool {
        // `$switch` only exists as an aggregation expression, it is never a field filter.
        let top = !self.started;
        self.started = true;
        value.write_query(writer, context, out);
        if top {
            let Some(target) = out
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
            else {
                log::error!("Failed to get the bson in WriteMatchExpression::visit_case");
                return false;
            };
            *target = doc! { "$expr": &*target }.into();
        }
        true
    }
}

struct NotRewriter<'p, 'a, 'h> {
    parent: &'p mut WriteMatchExpression<'a>,
    handled: &'h mut bool,
}
impl NotRewriter<'_, '_, '_> {
    const fn invert(op: BinaryOpType) -> Option<BinaryOpType> {
        match op {
            BinaryOpType::Equal => Some(BinaryOpType::NotEqual),
            BinaryOpType::NotEqual => Some(BinaryOpType::Equal),
            BinaryOpType::Less => Some(BinaryOpType::GreaterEqual),
            BinaryOpType::Greater => Some(BinaryOpType::LessEqual),
            BinaryOpType::LessEqual => Some(BinaryOpType::Greater),
            BinaryOpType::GreaterEqual => Some(BinaryOpType::Less),
            BinaryOpType::Like => Some(BinaryOpType::NotLike),
            BinaryOpType::NotLike => Some(BinaryOpType::Like),
            BinaryOpType::Regexp => Some(BinaryOpType::NotRegexp),
            BinaryOpType::NotRegexp => Some(BinaryOpType::Regexp),
            BinaryOpType::Glob => Some(BinaryOpType::NotGlob),
            BinaryOpType::NotGlob => Some(BinaryOpType::Glob),
            BinaryOpType::In => Some(BinaryOpType::NotIn),
            BinaryOpType::NotIn => Some(BinaryOpType::In),
            BinaryOpType::Is => Some(BinaryOpType::IsNot),
            BinaryOpType::IsNot => Some(BinaryOpType::Is),
            _ => None,
        }
    }
}
impl ExpressionVisitor for NotRewriter<'_, '_, '_> {
    fn visit_column(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &ColumnRef,
    ) -> bool {
        let rhs = Operand::LitBool(false);
        let rewritten = BinaryOp {
            op: BinaryOpType::Equal,
            lhs: value,
            rhs: &rhs,
        };
        rewritten.accept_visitor(self.parent, writer, context, out);
        *self.handled = true;
        true
    }
    fn visit_operand(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        if matches!(value, Operand::LitIdent(..) | Operand::LitField(..)) {
            let rhs = Operand::LitBool(false);
            let rewritten = BinaryOp {
                op: BinaryOpType::Equal,
                lhs: value,
                rhs: &rhs,
            };
            rewritten.accept_visitor(self.parent, writer, context, out);
            *self.handled = true;
            true
        } else {
            false
        }
    }
    fn visit_binary_op(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) -> bool {
        if let Some(op) = Self::invert(value.op) {
            let rewritten = BinaryOp {
                op,
                lhs: value.lhs,
                rhs: value.rhs,
            };
            rewritten.accept_visitor(self.parent, writer, context, out);
            *self.handled = true;
            true
        } else {
            false
        }
    }
}

#[derive(Default, Debug)]
pub struct NegateNumber {
    pub value: ValueOwned,
}
impl ExpressionVisitor for NegateNumber {
    fn visit_operand(
        &mut self,
        _writer: &dyn SqlWriter,
        _context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        match value {
            Operand::LitInt(v) => {
                if let Some(negated) = v.checked_neg() {
                    self.value = match i64::try_from(negated) {
                        Ok(narrowed) => narrowed.as_value(),
                        Err(_) => negated.as_value(),
                    };
                    return true;
                }
            }
            Operand::LitFloat(v) => {
                self.value = (-v).as_value();
                return true;
            }
            Operand::Variable(v) | &Operand::Value(v) => match v {
                Value::Int8(Some(v)) => {
                    if let Some(negated) = v.checked_neg() {
                        self.value = negated.as_value();
                        return true;
                    }
                }
                Value::Int16(Some(v)) => {
                    if let Some(negated) = v.checked_neg() {
                        self.value = negated.as_value();
                        return true;
                    }
                }
                Value::Int32(Some(v)) => {
                    if let Some(negated) = v.checked_neg() {
                        self.value = negated.as_value();
                        return true;
                    }
                }
                Value::Int64(Some(v)) => {
                    if let Some(negated) = v.checked_neg() {
                        self.value = negated.as_value();
                        return true;
                    }
                }
                Value::Int128(Some(v)) => {
                    if let Some(negated) = (**v).checked_neg() {
                        self.value = negated.as_value();
                        return true;
                    }
                }
                Value::Float32(Some(v)) => {
                    self.value = (-v).as_value();
                    return true;
                }
                Value::Float64(Some(v)) => {
                    self.value = (-v).as_value();
                    return true;
                }
                Value::Decimal(Some(v), ..) => {
                    self.value = (-v).as_value();
                    return true;
                }
                _ => {}
            },
            _ => {}
        }
        false
    }
}

#[derive(Default, Debug)]
pub struct RenderLambda {
    pub param: String,
    pub body: Bson,
    pub matched: bool,
}
impl RenderLambda {
    fn bind_var(bson: &mut Bson, param: &str) {
        match bson {
            Bson::String(s) => {
                if let Some(rest) = s.strip_prefix('$')
                    && (rest == param
                        || rest
                            .strip_prefix(param)
                            .is_some_and(|tail| tail.starts_with('.')))
                {
                    s.insert(0, '$');
                }
            }
            Bson::Array(items) => {
                for item in items {
                    Self::bind_var(item, param);
                }
            }
            Bson::Document(doc) => {
                for (k, v) in doc.iter_mut() {
                    if matches!(k.as_str(), "$filter" | "$map")
                        && let Bson::Document(inner) = v
                        && inner.get_str("as").ok() == Some(param)
                    {
                        if let Some(input) = inner.get_mut("input") {
                            Self::bind_var(input, param);
                        }
                        continue;
                    }
                    Self::bind_var(v, param);
                }
            }
            _ => {}
        }
    }
}
impl ExpressionVisitor for RenderLambda {
    fn visit_operand(
        &mut self,
        writer: &dyn SqlWriter,
        context: &mut Context,
        _out: &mut AnyQuery,
        value: &Operand,
    ) -> bool {
        let Operand::Lambda(params, body) = value else {
            return false;
        };
        let [param] = params else {
            log::error!("MongoDB lambdas expect 1 parameter, got {}", params.len());
            return false;
        };
        let mut query = MongoDBSqlWriter::make_prepared();
        body.write_query(writer, context, &mut query);
        let Some(mut bson) = query
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
            .map(mem::take)
        else {
            log::error!("Failed to render lambda body in MongoDBSqlWriter");
            return false;
        };
        Self::bind_var(&mut bson, param);
        self.param = (*param).to_string();
        self.body = bson;
        self.matched = true;
        true
    }
}
