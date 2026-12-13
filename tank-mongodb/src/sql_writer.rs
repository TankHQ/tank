use crate::{
    AggregatePayload, BatchPayload, CreateCollectionPayload, CreateDatabasePayload, DeletePayload,
    DropCollectionPayload, DropDatabasePayload, FieldType, FindManyPayload, FindOnePayload,
    InsertManyPayload, InsertOnePayload, IsField, MongoDBDriver, MongoDBPrepared, NegateNumber,
    Payload, RenderLambda, RowWrap, UpsertPayload, WriteMatchExpression, glob_to_regex,
    like_to_regex, value_to_bson,
};
use anyhow::anyhow;
use futures::future::Either;
use mongodb::{
    Namespace,
    bson::{self, Binary, Bson, Document, Regex, doc, spec::BinarySubtype},
    options::{
        AggregateOptions, CreateCollectionOptions, DeleteOptions, FindOneOptions, FindOptions,
        InsertManyOptions, InsertOneOptions, UpdateModifications, UpdateOptions,
    },
};
use std::{borrow::Cow, collections::HashMap, mem, ops::Deref, sync::Arc};
use tank_core::{
    AnyQuery, AsValue, BinaryOp, BinaryOpType, Case, ColumnDef, ColumnRef, Context,
    CreateSchemaQuery, CreateTableQuery, Dataset, DeleteQuery, DropSchemaQuery, DropTableQuery,
    Expression, FindOrder, Fragment, InsertIntoQuery, Interval, IsAggregateFunction, IsAsterisk,
    IsConstant, LiteralValue, Operand, Order, Result, Row, RowLabels, RowOwned, SelectQuery,
    SqlCoreWriter, SqlExpressionWriter, SqlFragmentWriter, SqlValueWriter, SqlWriter, TableRef,
    UnaryOp, UnaryOpType, Value, WriteCall, truncate_long,
};
use time::{Date, OffsetDateTime, PrimitiveDateTime, Time};
use uuid::Uuid;

macro_rules! write_value_fn {
    ($fn_name:ident, $ty:ty, $bson:path) => {
        fn $fn_name(&self, _context: &mut Context, out: &mut AnyQuery, value: $ty) {
            let Some(target) = out
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
            else {
                log::error!(
                    "Failed to get the bson in MongoDBSqlWriter::{}",
                    stringify!($fn_name)
                );
                return;
            };
            *target = $bson(value as _);
        }
    };
}

#[derive(Default)]
pub struct MongoDBSqlWriter {}

impl MongoDBSqlWriter {
    pub fn make_prepared() -> AnyQuery {
        AnyQuery::Prepared(Box::new(MongoDBPrepared::default()))
    }

    fn render_expr(&self, context: &mut Context, expr: &dyn Expression) -> Option<Bson> {
        let mut query = Self::make_prepared();
        expr.write_query(self, context, &mut query);
        query
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
            .map(mem::take)
    }

    fn render_lambda_call(
        &self,
        context: &mut Context,
        function: &str,
        args: &[&dyn Expression],
        body_key: &str,
    ) -> Option<Bson> {
        let mut out = AnyQuery::default();
        let (collection, body) =
            WriteCall::check_lambda_call(function, args, self, context, &mut out)?;
        let mut lambda = RenderLambda::default();
        if !body.accept_visitor(&mut lambda, self, context, &mut out) || !lambda.matched {
            log::error!("Failed to render {function} in MongoDBSqlWriter");
            return None;
        }
        let Some(input) = self.render_expr(context, collection) else {
            log::error!("Failed to render collection argument of {function} in MongoDBSqlWriter");
            return None;
        };
        let mut spec = doc! { "input": input, "as": lambda.param };
        spec.insert(body_key, lambda.body);
        Some(spec.into())
    }

    fn render_trim(&self, context: &mut Context, args: &[&dyn Expression]) -> Option<Bson> {
        let first = *args.first()?;
        let mut spec = doc! { "input": self.render_expr(context, first)? };
        if let Some(chars) = args.get(1) {
            spec.insert("chars", self.render_expr(context, *chars)?);
        }
        Some(spec.into())
    }

    /// INSERT ... SELECT as an aggregation, whose final `$merge` stage inserts the documents.
    fn write_insert_select<'a, Data: Dataset + 'a>(
        &self,
        out: &mut AnyQuery,
        table: &TableRef,
        columns: &[ColumnDef],
        query: &impl SelectQuery<Data>,
    ) {
        let mut select = AnyQuery::default();
        self.write_select(&mut select, query);
        let Some(select) = select.as_prepared::<MongoDBDriver>() else {
            log::error!("Failed to render the SELECT of MongoDBSqlWriter::write_insert_select");
            return;
        };
        let mut context = Context::fragment(Fragment::SqlInsertInto);
        context.counter = select.count;
        let (source, mut pipeline) = match select.take_payload() {
            Payload::Aggregate(v) => (v.table, v.pipeline),
            Payload::FindMany(v) => (
                v.table,
                Self::find_pipeline(
                    v.filter,
                    v.options.sort,
                    v.options.skip,
                    v.options.limit,
                    v.options.projection,
                ),
            ),
            Payload::FindOne(v) => (
                v.table,
                Self::find_pipeline(
                    v.filter,
                    v.options.sort,
                    v.options.skip,
                    Some(1),
                    v.options.projection,
                ),
            ),
            payload => {
                log::error!(
                    "Unexpected SELECT payload in MongoDBSqlWriter::write_insert_select: {payload:?}"
                );
                return;
            }
        };
        if !columns.is_empty()
            && let Some(last) = pipeline.last_mut()
            && let Ok(proj) = last.get_document_mut("$project")
            && proj.len() == columns.len()
        {
            let remapped = mem::take(proj)
                .into_iter()
                .zip(columns)
                .map(|((old_key, val), col)| {
                    let target_key = col.name().to_string();
                    let val = if val == Bson::Int32(1) && target_key != old_key {
                        Bson::String(format!("${old_key}"))
                    } else {
                        val
                    };
                    (target_key, val)
                })
                .collect();
            *proj = remapped;
        }
        let into: Bson = if table.schema.is_empty() {
            table.name.to_string().into()
        } else {
            doc! { "db": table.schema.as_ref(), "coll": table.name.as_ref() }.into()
        };
        pipeline.push(doc! {
            "$merge": { "into": into, "whenMatched": "fail", "whenNotMatched": "insert" }
        });
        let name = table.full_name(self.separator());
        Self::prepare_query(
            out,
            &mut context,
            AggregatePayload {
                table: source,
                pipeline,
                options: AggregateOptions::builder()
                    .comment(Bson::String(format!(
                        "Tank: insert the selected rows in {name}"
                    )))
                    .build(),
            }
            .into(),
        );
    }

    /// Aggregation stages equivalent to a find with these options.
    fn find_pipeline(
        filter: Bson,
        sort: Option<Document>,
        skip: Option<u64>,
        limit: Option<i64>,
        projection: Option<Document>,
    ) -> Vec<Document> {
        let mut pipeline = Vec::new();
        if let Bson::Document(filter) = filter
            && !filter.is_empty()
        {
            pipeline.push(doc! { "$match": filter });
        }
        if let Some(sort) = sort {
            pipeline.push(doc! { "$sort": sort });
        }
        if let Some(skip) = skip {
            pipeline.push(doc! { "$skip": skip as i64 });
        }
        if let Some(limit) = limit {
            pipeline.push(doc! { "$limit": limit });
        }
        if let Some(projection) = projection
            && !projection.is_empty()
        {
            pipeline.push(doc! { "$project": projection });
        }
        pipeline
    }

    pub fn make_unmatchable() -> Document {
        doc! {
            "_id": { "$exists": false }
        }
    }

    pub fn make_namespace(table_ref: &TableRef) -> Namespace {
        Namespace {
            db: table_ref.schema.to_string(),
            coll: table_ref.name.to_string(),
        }
    }

    pub(crate) fn prepare_query(query: &mut AnyQuery, context: &mut Context, payload: Payload) {
        if let Some(prepared) = query.as_prepared::<MongoDBDriver>() {
            if let Err(e) = prepared.add_payload(payload) {
                let error = e.context("While preparing the query (adding payload)");
                log::error!("{error:#}",);
            };
            prepared.count = context.counter;
        } else {
            if !query.is_empty() {
                log::error!(
                    "The query is not empty, MongoDBSqlWriter::prepare_query will drop the content",
                );
            }
            *query = AnyQuery::Prepared(Box::new(MongoDBPrepared::new(payload, context.counter)));
        }
    }

    pub fn expression_binary_op_key(value: BinaryOpType) -> &'static str {
        let result = match value {
            BinaryOpType::FieldAccess => "",
            BinaryOpType::Indexing => "$arrayElemAt",
            BinaryOpType::JsonAccess => "",
            BinaryOpType::JsonAccessText => "",
            BinaryOpType::Cast => "",
            BinaryOpType::Multiplication => "$multiply",
            BinaryOpType::Division => "$divide",
            BinaryOpType::Remainder => "$mod",
            BinaryOpType::Addition => "$add",
            BinaryOpType::Subtraction => "$subtract",
            BinaryOpType::ShiftLeft => "",
            BinaryOpType::ShiftRight => "",
            BinaryOpType::BitwiseAnd => "$bitAnd",
            BinaryOpType::BitwiseOr => "$bitOr",
            BinaryOpType::In => "$in",
            BinaryOpType::NotIn => "$nin",
            BinaryOpType::Is => "$eq",
            BinaryOpType::IsNot => "$ne",
            BinaryOpType::Like => "",
            BinaryOpType::NotLike => "",
            BinaryOpType::Regexp => "$regexMatch",
            BinaryOpType::NotRegexp => "",
            BinaryOpType::Glob => "",
            BinaryOpType::NotGlob => "",
            BinaryOpType::Equal => "$eq",
            BinaryOpType::NotEqual => "$ne",
            BinaryOpType::Less => "$lt",
            BinaryOpType::Greater => "$gt",
            BinaryOpType::LessEqual => "$lte",
            BinaryOpType::GreaterEqual => "$gte",
            BinaryOpType::And => "$and",
            BinaryOpType::Or => "$or",
            BinaryOpType::Alias => "",
            BinaryOpType::Assignment => "",
        };
        if result.is_empty() {
            log::error!("MongoDB does not support {value:?} binary operator");
        }
        result
    }
}

impl SqlCoreWriter for MongoDBSqlWriter {
    fn as_dyn(&self) -> &dyn SqlWriter {
        self
    }

    fn write_identifier(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        value: &str,
        _quoted: bool,
    ) {
        let out = if let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        {
            *target = Bson::String(String::new());
            let Bson::String(value) = target else {
                log::error!("Unexpected error, target must be a string here");
                return;
            };
            value
        } else {
            out.buffer()
        };
        out.push('$');
        out.push_str(value);
    }

    fn write_column_ref(&self, context: &mut Context, out: &mut AnyQuery, value: &ColumnRef) {
        if context.qualify_columns && !context.table_ref.name.is_empty() {
            let qualified = format!("{}.{}", context.table_ref.name, value.name);
            self.write_identifier(context, out, &qualified, false);
        } else {
            self.write_identifier(context, out, &value.name, false);
        }
    }
}

impl SqlValueWriter for MongoDBSqlWriter {
    fn write_value(&self, _context: &mut Context, out: &mut AnyQuery, value: &Value<'_>) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson while writing the value {value:?}");
            return;
        };
        *target = match value_to_bson(value) {
            Ok(v) => v,
            Err(e) => {
                let error = e.context(format!("While writing the value {value:?}"));
                log::error!("{error:#}");
                return;
            }
        };
    }

    fn write_null(&self, _context: &mut Context, out: &mut AnyQuery) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_none");
            return;
        };
        *target = Bson::Null;
    }

    write_value_fn!(write_bool, bool, Bson::Boolean);
    write_value_fn!(write_value_i8, i8, Bson::Int32);
    write_value_fn!(write_value_i16, i16, Bson::Int32);
    write_value_fn!(write_value_i32, i32, Bson::Int32);
    write_value_fn!(write_value_i64, i64, Bson::Int64);
    write_value_fn!(write_value_u8, u8, Bson::Int32);
    write_value_fn!(write_value_u16, u16, Bson::Int32);
    write_value_fn!(write_value_u32, u32, Bson::Int64);
    write_value_fn!(write_value_f32, f32, Bson::Double);
    write_value_fn!(write_value_f64, f64, Bson::Double);

    fn write_value_i128(&self, context: &mut Context, out: &mut AnyQuery, value: i128) {
        match i64::decode_value(value.as_value()) {
            Ok(v) => self.write_value_i64(context, out, v),
            Err(e) => {
                log::error!("{e:#}");
                return;
            }
        }
    }

    fn write_value_u64(&self, context: &mut Context, out: &mut AnyQuery, value: u64) {
        match i64::decode_value(value.as_value()) {
            Ok(v) => self.write_value_i64(context, out, v),
            Err(e) => {
                log::error!("{e:#}");
                return;
            }
        }
    }

    fn write_value_u128(&self, context: &mut Context, out: &mut AnyQuery, value: u128) {
        match i64::decode_value(value.as_value()) {
            Ok(v) => self.write_value_i64(context, out, v),
            Err(e) => {
                log::error!("{e:#}");
                return;
            }
        }
    }

    fn write_string(&self, _context: &mut Context, out: &mut AnyQuery, value: &str) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_string");
            return;
        };
        *target = Bson::String(value.into());
    }

    fn write_blob(&self, _context: &mut Context, out: &mut AnyQuery, value: &[u8]) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_blob");
            return;
        };
        *target = Bson::Binary(Binary {
            subtype: BinarySubtype::Generic,
            bytes: value.to_vec(),
        });
    }

    fn write_date(&self, _context: &mut Context, out: &mut AnyQuery, value: &Date) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_date");
            return;
        };
        let midnight = time::Time::MIDNIGHT;
        let date_time = PrimitiveDateTime::new(*value, midnight).assume_utc();
        *target = Bson::DateTime(bson::DateTime::from_millis(
            (date_time.unix_timestamp_nanos() / 1_000_000) as _,
        ))
    }

    fn write_time(&self, _context: &mut Context, out: &mut AnyQuery, value: &Time) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_time");
            return;
        };
        *target = Bson::String(Value::Time(Some(*value)).to_string())
    }

    fn write_timestamp(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        value: &PrimitiveDateTime,
    ) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_timestamp");
            return;
        };
        let ms = value.assume_utc().unix_timestamp_nanos() / 1_000_000;
        *target = Bson::DateTime(bson::DateTime::from_millis(ms as _));
    }

    fn write_timestamptz(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        value: &OffsetDateTime,
    ) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_timestamptz");
            return;
        };
        let ms = value.to_utc().unix_timestamp_nanos() / 1_000_000;
        *target = Bson::DateTime(bson::DateTime::from_millis(ms as _));
    }

    fn write_interval(&self, _context: &mut Context, _out: &mut AnyQuery, _value: &Interval) {
        log::error!("MongoDB does not support interval types");
        return;
    }

    fn write_uuid(&self, _context: &mut Context, out: &mut AnyQuery, value: &Uuid) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_uuid");
            return;
        };
        *target = Bson::Binary(Binary {
            subtype: BinarySubtype::Uuid,
            bytes: value.as_bytes().to_vec(),
        });
    }

    fn write_list(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &mut dyn Iterator<Item = &dyn Expression>,
        _t: Option<&Value<'_>>,
        _is_array: bool,
    ) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_list");
            return;
        };
        let Some(values) = value
            .map(|v| {
                let mut q = Self::make_prepared();
                v.write_query(self, context, &mut q);
                let Some(bson) = q
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                else {
                    return None;
                };
                Some(mem::take(bson))
            })
            .collect::<Option<_>>()
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_expression_list");
            return;
        };
        *target = Bson::Array(values);
    }

    fn write_tuple(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &mut dyn Iterator<Item = &dyn Expression>,
    ) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_expression_tuple");
            return;
        };
        let Some(values) = value
            .map(|v| {
                let mut q = Self::make_prepared();
                v.write_query(self, context, &mut q);
                let Some(bson) = q
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                else {
                    return None;
                };
                Some(mem::take(bson))
            })
            .collect::<Option<_>>()
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_expression_tuple");
            return;
        };
        *target = Bson::Array(values);
    }

    fn write_map(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        value: &HashMap<Value<'_>, Value<'_>>,
    ) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_map");
            return;
        };
        let mut doc = Document::new();
        for (k, v) in value.iter() {
            let Ok(k) = String::decode_value(k.clone()) else {
                log::error!("Unexpected tank::Value key: {k:?}, it is not convertible to String");
                return;
            };
            let v = match value_to_bson(v) {
                Ok(v) => v,
                Err(e) => {
                    let error = e.context(format!("While converting value {v:?} to bson"));
                    log::error!("{error:#}");
                    return;
                }
            };
            doc.insert(k, v);
        }
        *target = Bson::Document(doc);
    }

    fn write_struct(
        &self,
        _context: &mut Context,
        out: &mut AnyQuery,
        value: &[(String, Value<'_>)],
    ) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!("Failed to get the bson in MongoDBSqlWriter::write_value_struct");
            return;
        };
        let mut doc = Document::new();
        for (k, v) in value.iter() {
            let v = match value_to_bson(v) {
                Ok(v) => v,
                Err(e) => {
                    let error = e.context(format!("While converting value {v:?} to bson"));
                    log::error!("{error:#}");
                    return;
                }
            };
            doc.insert(k, v);
        }
        *target = Bson::Document(doc);
    }
}

impl SqlExpressionWriter for MongoDBSqlWriter {
    fn write_question_mark(&self, context: &mut Context, out: &mut AnyQuery) {
        let Some(target) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::current_bson)
        else {
            log::error!(
                "Failed to get the bson in MongoDBSqlWriter::write_expression_operand_question_mark"
            );
            return;
        };
        *target = Bson::String(format!("$$param_{}", context.counter));
        context.counter = context.counter.saturating_add(1);
    }

    fn write_unary_op(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &UnaryOp<&dyn Expression>,
    ) {
        match value.op {
            UnaryOpType::Negative => {
                let mut matcher = NegateNumber::default();
                if value.arg.accept_visitor(&mut matcher, self, context, out) {
                    self.write_value(context, out, &matcher.value);
                } else {
                    // TODO: Change when MongoDB introduces a better way to handle negative
                    BinaryOp {
                        op: BinaryOpType::Multiplication,
                        lhs: Operand::LitInt(-1),
                        rhs: value.arg,
                    }
                    .write_query(self, context, out);
                }
            }
            UnaryOpType::Not => {
                value.arg.write_query(self, context, out);
                let Some(target) = out
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                else {
                    log::error!(
                        "Failed to get the bson in MongoDBSqlWriter::write_expression_unary_op after writing the argument"
                    );
                    return;
                };
                *target = doc! { "$not": [mem::take(target)] }.into();
            }
        }
    }

    fn write_binary_op(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        value: &BinaryOp<&dyn Expression, &dyn Expression>,
    ) {
        match value.op {
            BinaryOpType::ShiftLeft => {
                return BinaryOp {
                    op: BinaryOpType::Multiplication,
                    lhs: value.lhs,
                    rhs: Operand::Call("POW", &[&Operand::LitInt(2), value.rhs]),
                }
                .write_query(self, context, out);
            }
            BinaryOpType::ShiftRight => {
                return Operand::Call(
                    "FLOOR",
                    &[&BinaryOp {
                        op: BinaryOpType::Division,
                        lhs: value.lhs,
                        rhs: Operand::Call("POW", &[&Operand::LitInt(2), value.rhs]),
                    }],
                )
                .write_query(self, context, out);
            }
            BinaryOpType::NotLike | BinaryOpType::NotRegexp | BinaryOpType::NotGlob => {
                return UnaryOp {
                    op: UnaryOpType::Not,
                    arg: BinaryOp {
                        op: match value.op {
                            BinaryOpType::NotLike => BinaryOpType::Like,
                            BinaryOpType::NotRegexp => BinaryOpType::Regexp,
                            BinaryOpType::NotGlob => BinaryOpType::Glob,
                            _ => {
                                log::error!("Unexpected negated binary operation");
                                BinaryOpType::Glob
                            }
                        },
                        lhs: value.lhs,
                        rhs: value.rhs,
                    },
                }
                .write_query(self, context, out);
            }
            // MongoDB is schemaless, render the operand as-is and let the value flow through
            BinaryOpType::Cast | BinaryOpType::Alias => {
                return value.lhs.write_query(self, context, out);
            }
            BinaryOpType::FieldAccess => {
                let Some(lhs) = self.render_expr(context, value.lhs) else {
                    log::error!(
                        "Failed to render lhs of FieldAccess in MongoDBSqlWriter::write_binary_op"
                    );
                    return;
                };
                let field = value.rhs.as_identifier(&mut Context::empty());
                let Some(target) = out
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                else {
                    log::error!(
                        "Failed to get target bson for FieldAccess in MongoDBSqlWriter::write_binary_op"
                    );
                    return;
                };
                *target = match lhs {
                    Bson::String(mut path)
                        if path.starts_with('$')
                            && !field.is_empty()
                            && !field.contains('.')
                            && !field.starts_with('$') =>
                    {
                        path.push('.');
                        path.push_str(&field);
                        Bson::String(path)
                    }
                    other => {
                        let field_bson: Bson = if field.starts_with('$') {
                            doc! { "$literal": field }.into()
                        } else {
                            Bson::String(field)
                        };
                        doc! { "$getField": { "field": field_bson, "input": other } }.into()
                    }
                };
                return;
            }
            BinaryOpType::Indexing | BinaryOpType::JsonAccess | BinaryOpType::JsonAccessText => {
                let Some(lhs) = self.render_expr(context, value.lhs) else {
                    log::error!(
                        "Failed to render lhs of {:?} in MongoDBSqlWriter::write_binary_op",
                        value.op
                    );
                    return;
                };
                let Some(rhs) = self.render_expr(context, value.rhs) else {
                    log::error!(
                        "Failed to render rhs of {:?} in MongoDBSqlWriter::write_binary_op",
                        value.op
                    );
                    return;
                };
                let rhs_is_const = value
                    .rhs
                    .accept_visitor(&mut IsConstant, self, context, out);
                let Some(target) = out
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                else {
                    log::error!(
                        "Failed to get target bson for {:?} in MongoDBSqlWriter::write_binary_op",
                        value.op
                    );
                    return;
                };
                *target = match (lhs, rhs) {
                    (lhs, idx @ (Bson::Int32(_) | Bson::Int64(_))) => {
                        doc! { "$arrayElemAt": [lhs, idx] }.into()
                    }
                    (lhs, rhs)
                        if value.op == BinaryOpType::Indexing
                            && !(rhs_is_const && matches!(rhs, Bson::String(_))) =>
                    {
                        doc! { "$arrayElemAt": [lhs, rhs] }.into()
                    }
                    (Bson::String(mut path), Bson::String(key))
                        if path.starts_with('$')
                            && !key.is_empty()
                            && !key.contains('.')
                            && !key.starts_with('$') =>
                    {
                        path.push('.');
                        path.push_str(&key);
                        Bson::String(path)
                    }
                    (lhs, rhs) => {
                        // A constant string key starting with `$` must be wrapped in `$literal`
                        // so MongoDB does not evaluate it as a field path reference.
                        let field = match rhs {
                            Bson::String(s) if rhs_is_const && s.starts_with('$') => {
                                doc! { "$literal": s }.into()
                            }
                            other => other,
                        };
                        doc! { "$getField": { "field": field, "input": lhs } }.into()
                    }
                };
                return;
            }
            _ => {}
        }
        let Some(document) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::switch_to_document)
        else {
            log::error!(
                "The query provided to write_expression_binary_op (out) does not have a document to write the content into"
            );
            return;
        };
        let lhs = {
            let mut lhs = MongoDBSqlWriter::make_prepared();
            value.lhs.write_query(self, context, &mut lhs);
            let Some(lhs) = lhs
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
            else {
                log::error!(
                    "Unexpected error while rendering the lhs of the binary expression, failed to get the bson object"
                );
                return;
            };
            lhs
        };
        let mut rhs = {
            let mut rhs = MongoDBSqlWriter::make_prepared();
            value.rhs.write_query(self, context, &mut rhs);
            let Some(rhs) = rhs
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
            else {
                log::error!(
                    "Unexpected error while rendering the rhs of the binary expression, failed to get the bson object"
                );
                return;
            };
            rhs
        };
        let mut op = value.op;
        if matches!(value.op, BinaryOpType::Like | BinaryOpType::Glob) {
            let Bson::String(pattern) = rhs else {
                log::error!(
                    "MongoDB can handle LIKE/GLOB operations but only if the pattern is a string literal (to transform it in $regexMatch)"
                );
                return;
            };
            let regex = if value.op == BinaryOpType::Glob {
                glob_to_regex(&pattern)
            } else {
                like_to_regex(&pattern)
            };
            op = BinaryOpType::Regexp;
            rhs = Bson::RegularExpression(Regex {
                pattern: regex.into(),
                options: "s".into(),
            });
        }
        let key = Self::expression_binary_op_key(op).to_string();
        document.insert(
            key,
            match op {
                BinaryOpType::Regexp => Bson::Document(doc! {
                    "input": lhs,
                    "regex": rhs,
                }),
                _ => Bson::Array(vec![lhs, rhs]),
            },
        );
    }

    fn write_case(&self, context: &mut Context, out: &mut AnyQuery, value: &Case) {
        let mut render = |expression: &dyn Expression| {
            let mut query = Self::make_prepared();
            expression.write_query(self, context, &mut query);
            query
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
                .unwrap_or_else(|| {
                    log::error!("Failed to render a CASE operand in MongoDBSqlWriter::write_case");
                    Bson::Null
                })
        };
        let compared = value.value.map(&mut render);
        let branches = value
            .when
            .iter()
            .map(|(when, then)| {
                let when = render(*when);
                doc! {
                    "case": match &compared {
                        Some(compared) => doc! { "$eq": [compared.clone(), when] }.into(),
                        None => when,
                    },
                    "then": render(*then),
                }
            })
            .collect::<Vec<_>>();
        // Unlike SQL, `$switch` fails when no branch matches and there is no default.
        let default = value.otherwise.map(&mut render).unwrap_or(Bson::Null);
        let Some(document) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::switch_to_document)
        else {
            log::error!(
                "The query provided to write_case (out) does not have a document to write the content into"
            );
            return;
        };
        document.insert("$switch", doc! { "branches": branches, "default": default });
    }

    fn write_call(
        &self,
        context: &mut Context,
        out: &mut AnyQuery,
        function: &str,
        args: &[&dyn Expression],
    ) {
        let mut always_array = false;
        let (function, arg) = match function {
            s if s.eq_ignore_ascii_case("abs") => ("$abs", None),
            s if s.eq_ignore_ascii_case("acos") => ("$acos", None),
            s if s.eq_ignore_ascii_case("asin") => ("$asin", None),
            s if s.eq_ignore_ascii_case("atan") => ("$atan", None),
            s if s.eq_ignore_ascii_case("atan2") => ("$atan2", None),
            s if s.eq_ignore_ascii_case("avg") => ("$avg", None),
            s if s.eq_ignore_ascii_case("ceil") => ("$ceil", None),
            s if s.eq_ignore_ascii_case("coalesce") => {
                if let [arg] = args {
                    return arg.write_query(self, context, out);
                }
                ("$ifNull", None)
            }
            s if s.eq_ignore_ascii_case("concat") => {
                always_array = true;
                ("$concat", None)
            }
            s if s.eq_ignore_ascii_case("cos") => ("$cos", None),
            s if s.eq_ignore_ascii_case("count") => {
                return self.write_call(context, out, "sum", &[&Operand::LitInt(1)]);
            }
            s if s.eq_ignore_ascii_case("current_date") && args.is_empty() => (
                "$dateTrunc",
                Some(doc! { "date": "$$NOW", "unit": "day" }.into()),
            ),
            s if s.eq_ignore_ascii_case("current_timestamp") && args.is_empty() => {
                let Some(target) = out
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                else {
                    log::error!("Failed to get the bson in MongoDBSqlWriter::write_call");
                    return;
                };
                *target = Bson::String("$$NOW".into());
                return;
            }
            s if s.eq_ignore_ascii_case("current_timestamp_ms") && args.is_empty() => {
                ("$toLong", Some(Bson::String("$$NOW".into())))
            }
            s if s.eq_ignore_ascii_case("day") && args.len() == 1 => ("$dayOfMonth", None),
            s if s.eq_ignore_ascii_case("exp") => ("$exp", None),
            s if s.eq_ignore_ascii_case("filter") => {
                let Some(spec) = self.render_lambda_call(context, "FILTER", args, "cond") else {
                    return;
                };
                ("$filter", Some(spec))
            }
            s if s.eq_ignore_ascii_case("floor") => ("$floor", None),
            s if s.eq_ignore_ascii_case("hour") && args.len() == 1 => ("$hour", None),
            s if s.eq_ignore_ascii_case("length") => ("$strLenCP", None),
            s if s.eq_ignore_ascii_case("log") => ("$ln", None),
            s if s.eq_ignore_ascii_case("log10") => ("$log10", None),
            s if s.eq_ignore_ascii_case("lower") => ("$toLower", None),
            s if s.eq_ignore_ascii_case("ltrim") && matches!(args.len(), 1 | 2) => {
                let Some(spec) = self.render_trim(context, args) else {
                    log::error!("Failed to render LTRIM in MongoDBSqlWriter");
                    return;
                };
                ("$ltrim", Some(spec))
            }
            s if s.eq_ignore_ascii_case("max") => ("$max", None),
            s if s.eq_ignore_ascii_case("min") => ("$min", None),
            s if s.eq_ignore_ascii_case("minute") && args.len() == 1 => ("$minute", None),
            s if s.eq_ignore_ascii_case("month") && args.len() == 1 => ("$month", None),
            s if s.eq_ignore_ascii_case("nullif") => {
                let [lhs, rhs] = args else {
                    log::error!("Failed to render arguments of NULLIF in MongoDBSqlWriter");
                    return;
                };
                let (Some(lhs), Some(rhs)) = (
                    self.render_expr(context, *lhs),
                    self.render_expr(context, *rhs),
                ) else {
                    log::error!("Failed to render arguments of NULLIF in MongoDBSqlWriter");
                    return;
                };
                (
                    "$cond",
                    Some(Bson::Array(vec![
                        doc! { "$eq": [lhs.clone(), rhs] }.into(),
                        Bson::Null,
                        lhs,
                    ])),
                )
            }
            s if s.eq_ignore_ascii_case("pow") => ("$pow", None),
            s if s.eq_ignore_ascii_case("replace") => {
                let [input, find, replacement] = args else {
                    log::error!("Failed to render arguments of REPLACE in MongoDBSqlWriter");
                    return;
                };
                let (Some(input), Some(find), Some(replacement)) = (
                    self.render_expr(context, *input),
                    self.render_expr(context, *find),
                    self.render_expr(context, *replacement),
                ) else {
                    log::error!("Failed to render arguments of REPLACE in MongoDBSqlWriter");
                    return;
                };
                (
                    "$replaceAll",
                    Some(doc! { "input": input, "find": find, "replacement": replacement }.into()),
                )
            }
            s if s.eq_ignore_ascii_case("round") => ("$round", None),
            s if s.eq_ignore_ascii_case("rtrim") && matches!(args.len(), 1 | 2) => {
                let Some(spec) = self.render_trim(context, args) else {
                    log::error!("Failed to render RTRIM in MongoDBSqlWriter");
                    return;
                };
                ("$rtrim", Some(spec))
            }
            s if s.eq_ignore_ascii_case("second") && args.len() == 1 => ("$second", None),
            s if s.eq_ignore_ascii_case("sin") => ("$sin", None),
            s if s.eq_ignore_ascii_case("sqrt") => ("$sqrt", None),
            s if s.eq_ignore_ascii_case("sum") => ("$sum", None),
            s if s.eq_ignore_ascii_case("tan") => ("$tan", None),
            s if s.eq_ignore_ascii_case("transform") => {
                let Some(spec) = self.render_lambda_call(context, "TRANSFORM", args, "in") else {
                    return;
                };
                ("$map", Some(spec))
            }
            s if s.eq_ignore_ascii_case("trim") && matches!(args.len(), 1 | 2) => {
                let Some(spec) = self.render_trim(context, args) else {
                    log::error!("Failed to render TRIM in MongoDBSqlWriter");
                    return;
                };
                ("$trim", Some(spec))
            }
            s if s.eq_ignore_ascii_case("unix_timestamp_ms") && args.len() == 1 => {
                ("$toLong", None)
            }
            s if s.eq_ignore_ascii_case("upper") => ("$toUpper", None),
            s if s.eq_ignore_ascii_case("year") && args.len() == 1 => ("$year", None),
            s => {
                log::error!("Unknown function: ${s}");
                return;
            }
        };
        let Some(document) = out
            .as_prepared::<MongoDBDriver>()
            .and_then(MongoDBPrepared::switch_to_document)
        else {
            log::error!(
                "The query provided to write_expression_call (out) does not have a document to write the content into"
            );
            return;
        };
        let arg = match arg {
            Some(arg) => arg,
            None => {
                let mut query = Self::make_prepared();
                if let ([arg], false) = (args, always_array) {
                    arg.write_query(self, context, &mut query);
                } else {
                    self.write_list(
                        context,
                        &mut query,
                        &mut args.iter().map(Deref::deref),
                        None,
                        false,
                    );
                }
                let Some(arg) = query
                    .as_prepared::<MongoDBDriver>()
                    .and_then(MongoDBPrepared::current_bson)
                    .map(mem::take)
                else {
                    log::error!(
                        "The query returned from write_query (out) does not have a current bson"
                    );
                    return;
                };
                arg
            }
        };
        document.insert(function, arg);
    }

    fn write_lambda(
        &self,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _params: &[&str],
        _body: &dyn Expression,
    ) {
        log::error!("MongoDB does not support lambda expressions");
    }
}

impl SqlFragmentWriter for MongoDBSqlWriter {}

impl SqlWriter for MongoDBSqlWriter {
    fn write_create_schema(&self, out: &mut AnyQuery, query: impl CreateSchemaQuery)
    where
        Self: Sized,
    {
        Self::prepare_query(
            out,
            &mut Context::empty(),
            CreateDatabasePayload {
                table: query.get_table().clone(),
            }
            .into(),
        );
    }

    fn write_drop_schema(&self, out: &mut AnyQuery, query: impl DropSchemaQuery)
    where
        Self: Sized,
    {
        Self::prepare_query(
            out,
            &mut Context::empty(),
            DropDatabasePayload {
                table: query.get_table().clone(),
            }
            .into(),
        );
    }

    fn write_create_table(&self, out: &mut AnyQuery, query: impl CreateTableQuery)
    where
        Self: Sized,
    {
        let table = query.get_table().clone();
        let name = table.full_name(self.separator());
        Self::prepare_query(
            out,
            &mut Context::empty(),
            CreateCollectionPayload {
                table: table.clone(),
                options: CreateCollectionOptions::builder()
                    .comment(Bson::String(format!("Tank: create collection {name}")))
                    .build(),
            }
            .into(),
        );
    }

    fn write_column_comment(
        &self,
        _context: &mut Context,
        _out: &mut AnyQuery,
        _column: &ColumnDef,
    ) {
    }

    fn write_drop_table(&self, out: &mut AnyQuery, query: impl DropTableQuery)
    where
        Self: Sized,
    {
        Self::prepare_query(
            out,
            &mut Context::empty(),
            DropCollectionPayload {
                table: query.get_table().clone(),
            }
            .into(),
        );
    }

    fn write_select<'a, Data>(&self, out: &mut AnyQuery, query: impl SelectQuery<Data>)
    where
        Self: Sized,
        Data: Dataset + 'a,
    {
        let Some(table) = query.get_from() else {
            log::error!("The query does not have the FROM clause");
            return;
        };
        let table = table.table_ref();
        if table.name.is_empty() {
            log::error!(
                "The table is not specified in the dataset (if it is a JOIN, MongoDB does not support it)"
            );
            return;
        }
        let mut context = Context::fragment(Fragment::SqlSelect);
        context.quote_identifiers = false;
        let name = table.full_name(self.separator());
        let mut group_by = query.get_group_by().peekable();
        let mut group = Document::new();
        let mut is_aggregate = group_by.peek().is_some();
        macro_rules! update_group {
            ($column:expr, $name:expr, $bson:expr, $is_aggregate:expr) => {
                if $is_aggregate {
                    group.insert($name, $bson);
                    is_aggregate = true;
                } else {
                    match group.entry("_id".into()).or_insert(Document::new().into()) {
                        Bson::Document(document) => {
                            document.insert($name, $bson);
                        }
                        _ => log::error!("Unexpected error, `_id` field is not a document"),
                    }
                }
            };
        }
        fn get_name(expression: impl Expression, qualify: bool) -> String {
            expression.as_identifier(&mut Context {
                qualify_columns: qualify,
                quote_identifiers: false,
                ..Default::default()
            })
        }
        let mut project = Some(Document::new());
        let mut is_asterisk = true;
        let mut aggregate_aliases: Vec<(Bson, String)> = Vec::new();
        for column in query.get_select() {
            if is_asterisk {
                if !column.accept_visitor(
                    &mut IsAsterisk,
                    self,
                    &mut context,
                    &mut Default::default(),
                ) {
                    is_asterisk = false
                } else {
                    continue;
                }
            }
            let name = get_name(&column, false);
            let mut query = Self::make_prepared();
            column.write_query(self, &mut context, &mut query);
            let Some(mut bson) = query
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
            else {
                log::error!(
                    "Failed to get the bson in MongoDBSqlWriter::write_select while rendering the column {}",
                    truncate_long(&name)
                );
                return;
            };
            let aggregate_function =
                column.accept_visitor(&mut IsAggregateFunction, self, &mut context, out);
            if !aggregate_function
                && column.accept_visitor(&mut IsConstant, self, &mut context, out)
            {
                bson = doc! { "$literal": bson }.into();
            }
            aggregate_aliases.push((
                bson.clone(),
                if aggregate_function {
                    name.clone()
                } else {
                    format!("_id.{name}")
                },
            ));
            update_group!(column, name.clone(), bson.clone(), aggregate_function);
            if aggregate_function {
                bson = Bson::String(format!("${name}"));
            } else if column.accept_visitor(&mut IsField::default(), self, &mut context, out) {
                bson = Bson::String(format!("$_id.{name}"))
            }
            if let Some(project) = &mut project {
                project.insert(name, bson);
            }
        }
        let aggregate_aliases = Arc::new(aggregate_aliases);
        if is_asterisk && query.is_distinct() && !table.columns.is_empty() {
            is_asterisk = false;
            for column in table.columns.iter() {
                let name = column.name().to_string();
                update_group!(
                    column,
                    name.clone(),
                    Bson::String(format!("${name}")),
                    false
                );
                if let Some(project) = &mut project {
                    project.insert(name.clone(), Bson::String(format!("$_id.{name}")));
                }
            }
        }
        if is_asterisk {
            project = None;
        }
        let where_expr = if let Some(where_expr) = query.get_where() {
            let mut context = context.switch_fragment(Fragment::SqlSelectWhere);
            let mut query = Self::make_prepared();
            where_expr.accept_visitor(
                &mut WriteMatchExpression::new(),
                self,
                &mut context.current,
                &mut query,
            );
            let Some(Bson::Document(document)) = query
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
            else {
                log::error!(
                    "Failed to get the bson in MongoDBSqlWriter::write_select while rendering the WHERE clause"
                );
                return;
            };
            document
        } else {
            Default::default()
        };
        for column in group_by {
            let name = get_name(&column, false);
            let mut context = context.switch_fragment(Fragment::SqlSelectGroupBy);
            let mut query = Self::make_prepared();
            column.write_query(self, &mut context.current, &mut query);
            let Some(mut bson) = query
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
            else {
                log::error!(
                    "Failed to get the bson in MongoDBSqlWriter::write_select while rendering the {} column",
                    truncate_long(&name)
                );
                return;
            };
            let aggregate_function =
                column.accept_visitor(&mut IsAggregateFunction, self, &mut context.current, out);
            if !aggregate_function
                && column.accept_visitor(&mut IsConstant, self, &mut context.current, out)
            {
                bson = doc! { "$literal": bson }.into();
            }
            update_group!(column, name, bson, aggregate_function);
        }
        let aggregate_pipeline = is_aggregate || query.is_distinct();
        let known_columns = Arc::new(group.keys().collect::<Vec<_>>());
        let mut having = Bson::Null;
        if let Some(condition) = query.get_having() {
            let mut context = context.switch_fragment(Fragment::SqlSelectHaving);
            let mut context = context.current.switch_table("_id".into());
            let mut query = Self::make_prepared();
            let mut matcher = WriteMatchExpression {
                known_columns: known_columns.clone(),
                aggregate_aliases: aggregate_aliases.clone(),
                ..Default::default()
            };
            condition.accept_visitor(&mut matcher, self, &mut context.current, &mut query);
            let Some(bson) = query
                .as_prepared::<MongoDBDriver>()
                .and_then(MongoDBPrepared::current_bson)
                .map(mem::take)
            else {
                log::error!(
                    "Failed to get the bson in MongoDBSqlWriter::write_select while rendering the HAVING clause"
                );
                return;
            };
            having = bson;
        }
        let mut sort = Document::new();
        {
            for order in query.get_order_by() {
                let mut context = context.switch_fragment(Fragment::SqlSelectOrderBy);
                let is_asc = {
                    let find_order = &mut FindOrder::default();
                    order.accept_visitor(find_order, self, &mut context.current, out);
                    find_order.order == Order::ASC
                };
                let mut is_field = IsField {
                    known_columns: known_columns.clone(),
                    aggregate_aliases: if aggregate_pipeline {
                        aggregate_aliases.clone()
                    } else {
                        Default::default()
                    },
                    allow_nested: true,
                    ..Default::default()
                };
                order.accept_visitor(&mut is_field, self, &mut context.current, out);
                let is_column = |c| {
                    group
                        .get_document("_id")
                        .map(|v| v.keys().find(|v| *v == c).is_some())
                        .unwrap_or_default()
                };
                let field = match is_field.field {
                    FieldType::None => {
                        log::error!(
                            "Unexpected ordering on {}, known columns: {:?}",
                            order.as_identifier(&mut Default::default()),
                            known_columns.clone()
                        );
                        return;
                    }
                    FieldType::Identifier(v) => v,
                    FieldType::Column(v) => {
                        if aggregate_pipeline && is_column(&v.name) {
                            format!("_id.{}", v.name)
                        } else {
                            v.name.into_owned()
                        }
                    }
                };
                sort.insert(field, Bson::Int32(if is_asc { 1 } else { -1 }));
            }
        }
        if aggregate_pipeline {
            if let (Ok(group_id), Some(project)) = (group.get_document("_id"), &mut project) {
                for key in group_id.keys() {
                    if let Some(value) = project.get_mut(key) {
                        *value = Bson::String(format!("$_id.{key}"));
                    }
                }
            }
        } else if let Some(project) = &mut project {
            for (_k, v) in project.iter_mut() {
                if let Bson::String(value) = v
                    && value.starts_with("$_id.")
                {
                    *v = Bson::Int32(1);
                }
            }
        }
        let limit = query.get_limit();
        let offset = query.get_offset();
        let payload: Payload = if aggregate_pipeline {
            let mut pipeline = Vec::new();
            if !where_expr.is_empty() {
                pipeline.push(doc! { "$match": where_expr });
            }
            if !group.is_empty() {
                group.entry("_id".into()).or_insert_with(|| {
                    project = None;
                    Bson::Null.into()
                });
                pipeline.push(doc! { "$group": group });
            }
            if !matches!(having, Bson::Null) {
                pipeline.push(doc! { "$match": having });
            }
            if !sort.is_empty() {
                pipeline.push(doc! { "$sort": sort });
            }
            if let Some(offset) = offset {
                pipeline.push(doc! { "$skip": offset as i64 });
            }
            if let Some(limit) = limit {
                pipeline.push(doc! { "$limit": limit });
            }
            if let Some(project) = project
                && !project.is_empty()
            {
                pipeline.push(doc! { "$project": project })
            }
            AggregatePayload {
                table,
                pipeline: pipeline.into(),
                options: AggregateOptions::builder()
                    .comment(Bson::String(format!("Tank: aggregate on {name}")))
                    .build(),
            }
            .into()
        } else if limit == Some(1) {
            FindOnePayload {
                table,
                filter: where_expr.into(),
                options: FindOneOptions::builder()
                    .comment(Bson::String(format!("Tank: select one entity from {name}")))
                    .projection(project)
                    .sort(if !sort.is_empty() { Some(sort) } else { None })
                    .skip(offset.map(|v| v as _))
                    .build(),
            }
            .into()
        } else {
            FindManyPayload {
                table,
                filter: where_expr.into(),
                options: FindOptions::builder()
                    .comment(Bson::String(format!("Tank: select entities from {name}")))
                    .projection(project)
                    .sort(if !sort.is_empty() { Some(sort) } else { None })
                    .skip(offset.map(|v| v as _))
                    .limit(limit.map(|v| v as _))
                    .build(),
            }
            .into()
        };
        Self::prepare_query(out, &mut context, payload);
    }

    fn write_insert(&self, out: &mut AnyQuery, query: impl InsertIntoQuery)
    where
        Self: Sized,
    {
        let table = query.get_table();
        let columns = query.get_columns();
        let update = query.get_update();
        let rows = match query.get_values() {
            Either::Left(rows) => rows,
            Either::Right(select) => return self.write_insert_select(out, table, columns, select),
        };
        let name = table.full_name(self.separator()).into_owned();
        let labels: RowLabels = columns.iter().map(|c| c.name().to_string()).collect();
        let rows = rows
            .into_iter()
            .map(|row| {
                row.map(LiteralValue::new)
                    .collect::<Result<Vec<_>>>()
                    .map(|values| RowOwned::new(labels.clone(), values))
            })
            .collect::<Result<Vec<_>>>();
        let mut rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                log::error!("Cannot insert into MongoDB: {error:#}");
                return;
            }
        };
        if rows.is_empty() {
            return;
        }
        let mut context = Context::fragment(Fragment::SqlInsertInto);
        context.quote_identifiers = false;
        let payload: Payload = if update {
            if table.primary_key().next().is_none() {
                log::error!(
                    "Upserting rows in {name} needs the table primary key, use the `Entity::table()` as target"
                );
                return;
            }
            let upserts = rows.drain(..).filter_map(|row| {
                let filter = table
                    .primary_key()
                    .map(|col| {
                        let value = row.get_column(col.name()).ok_or_else(|| {
                            anyhow!(
                                "The row has no value for the primary key column `{}`",
                                col.name()
                            )
                        })?;
                        Ok((col.name().to_string(), value_to_bson(&value)?))
                    })
                    .collect::<Result<Document>>();
                let modifications = RowWrap(Cow::Borrowed(&row)).try_into();
                match (filter, modifications) {
                    (Ok(filter), Ok(modifications)) => Some(UpsertPayload {
                        table: table.clone(),
                        filter: filter.into(),
                        modifications: UpdateModifications::Document(
                            doc! { "$set": Document::from(modifications) },
                        ),
                        options: UpdateOptions::builder()
                            .upsert(true)
                            .comment(Bson::String(format!("Tank: upsert rows in {name}")))
                            .build(),
                    }),
                    (Err(e), _) | (_, Err(e)) => {
                        log::error!("{:#}", e.context("While rendering the row to upsert"));
                        None
                    }
                }
            });
            let mut upserts = upserts.map(Payload::from).collect::<Vec<_>>();
            if upserts.len() == 1
                && let Some(upsert) = upserts.pop()
            {
                upsert
            } else {
                BatchPayload {
                    batch: upserts,
                    options: Default::default(),
                }
                .into()
            }
        } else if rows.len() == 1
            && let Some(row) = rows.pop()
        {
            InsertOnePayload {
                table: table.clone(),
                row,
                options: InsertOneOptions::builder()
                    .comment(Bson::String(format!("Tank: insert one row in {name}")))
                    .build(),
            }
            .into()
        } else {
            InsertManyPayload {
                table: table.clone(),
                rows,
                options: InsertManyOptions::builder()
                    .comment(Bson::String(format!("Tank: insert rows in {name}")))
                    .build(),
            }
            .into()
        };
        Self::prepare_query(out, &mut context, payload);
    }

    fn write_delete<Data>(&self, out: &mut AnyQuery, query: impl DeleteQuery<Data>)
    where
        Self: Sized,
        Data: Dataset,
    {
        let table = query.get_from().table_ref();
        let name = table.full_name(self.separator());
        let mut context = Context::fragment(Fragment::SqlDeleteFromWhere);
        context.quote_identifiers = false;
        Self::prepare_query(
            out,
            &mut context,
            DeletePayload {
                table,
                filter: Default::default(),
                options: DeleteOptions::builder()
                    .comment(Bson::String(format!("Tank: delete entities from {name}")))
                    .build(),
                single: false,
            }
            .into(),
        );
        match query.get_where() {
            Some(condition) => {
                condition.accept_visitor(&mut WriteMatchExpression::new(), self, &mut context, out);
            }
            None => {
                false.accept_visitor(&mut WriteMatchExpression::new(), self, &mut context, out);
            }
        }
        let Some(prepared) = out.as_prepared::<MongoDBDriver>() else {
            return;
        };
        prepared.count = context.counter;
    }
}
