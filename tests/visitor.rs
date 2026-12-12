use std::sync::Arc;
use tank::{
    AnyQuery, CollectionType, Context, Entity, Expression, ExpressionVisitor, FindOrder, Fragment,
    GenericSqlWriter, IsAggregateFunction, IsAlias, IsAsterisk, IsConstant, IsFalse, IsLambda,
    IsQuestionMark, IsTrue, Operand, Order, Value, ValueOwned, WriteCall, WriteInList, cols, expr,
};

#[derive(Entity)]
struct Table {
    pub col_a: i64,
    #[tank(name = "second_column")]
    pub col_b: i128,
    pub str_column: String,
}

const WRITER: GenericSqlWriter = GenericSqlWriter {};

#[test]
fn visitor_boolean() {
    let mut out = Default::default();
    let mut ctx = Default::default();
    let e = expr!(true);
    assert!(e.accept_visitor(&mut IsTrue, &WRITER, &mut ctx, &mut out));
    let e = expr!(false);
    assert!(!e.accept_visitor(&mut IsTrue, &WRITER, &mut ctx, &mut out));
    let e = expr!(42);
    assert!(!e.accept_visitor(&mut IsTrue, &WRITER, &mut ctx, &mut out));
    let e = expr!(false);
    assert!(e.accept_visitor(&mut IsFalse, &WRITER, &mut ctx, &mut out));
    let e = expr!(true);
    assert!(!e.accept_visitor(&mut IsFalse, &WRITER, &mut ctx, &mut out));
}

#[test]
fn visitor_is_constant() {
    let mut out = Default::default();
    let mut ctx = Default::default();
    let e = expr!(42);
    assert!(e.accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    let e = expr!(NULL);
    assert!(e.accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    let e = expr!("hello");
    assert!(e.accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    let e = expr!(3.14);
    assert!(e.accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    let e = expr!(true);
    assert!(e.accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    // Column reference is not constant
    let e = expr!(Table::col_a);
    assert!(!e.accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    assert!(expr!([1, 2, 3]).accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    assert!(expr!((1, 2)).accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    assert!(expr!((1, [3, 4])).accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    assert!(!expr!((1, ?)).accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    assert!(!expr!([1, col]).accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    assert!(!expr!([alpha, bravo]).accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
    assert!(expr!(true as total).accept_visitor(&mut IsConstant, &WRITER, &mut ctx, &mut out));
}

#[test]
fn visitor_is_aggregate() {
    let mut out = Default::default();
    let mut ctx = Default::default();
    let e = expr!(COUNT(*));
    assert!(e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));
    let e = expr!(SUM(Table::col_a));
    assert!(e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));
    let e = expr!(AVG(Table::col_a));
    assert!(e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));
    let e = expr!(MIN(Table::col_a));
    assert!(e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));
    let e = expr!(MAX(Table::col_a));
    assert!(e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));

    // Non-aggregate
    let e = expr!(ABS(Table::col_a));
    assert!(!e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));
    let e = expr!(Table::col_a);
    assert!(!e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));
    let e = expr!(42);
    assert!(!e.accept_visitor(&mut IsAggregateFunction, &WRITER, &mut ctx, &mut out));
    assert!(expr!(COUNT(*) as n).accept_visitor(
        &mut IsAggregateFunction,
        &WRITER,
        &mut ctx,
        &mut out
    ));
}

#[test]
fn visitor_markers() {
    let mut out = Default::default();
    let mut ctx = Default::default();
    let e = expr!(*);
    assert!(e.accept_visitor(&mut IsAsterisk, &WRITER, &mut ctx, &mut out));
    let e = expr!(42);
    assert!(!e.accept_visitor(&mut IsAsterisk, &WRITER, &mut ctx, &mut out));
    let e = expr!(?);
    assert!(e.accept_visitor(&mut IsQuestionMark, &WRITER, &mut ctx, &mut out));
    let e = expr!(42);
    assert!(!e.accept_visitor(&mut IsQuestionMark, &WRITER, &mut ctx, &mut out));
    let e = expr!(|x| x > 0);
    assert!(e.accept_visitor(&mut IsLambda, &WRITER, &mut ctx, &mut out));
    let e = expr!(42);
    assert!(!e.accept_visitor(&mut IsLambda, &WRITER, &mut ctx, &mut out));
}

#[test]
fn visitor_is_alias() {
    let mut out = Default::default();
    let mut ctx = Default::default();
    let mut alias_visitor = IsAlias::default();
    let e = expr!(Table::col_a as my_alias);
    assert!(e.accept_visitor(&mut alias_visitor, &WRITER, &mut ctx, &mut out));
    // Non-alias
    let mut alias_visitor2 = IsAlias::default();
    let e = expr!(Table::col_a);
    assert!(!e.accept_visitor(&mut alias_visitor2, &WRITER, &mut ctx, &mut out));
    assert!(!expr!(1 + 2).accept_visitor(&mut alias_visitor2, &WRITER, &mut ctx, &mut out));
}

#[test]
fn visitor_find_order() {
    let mut out = Default::default();
    let mut ctx = Default::default();
    {
        let mut finder = FindOrder::default();
        let binding = cols!(Table::col_a ASC);
        let ordered = &binding[0];
        assert!(ordered.accept_visitor(&mut finder, &WRITER, &mut ctx, &mut out));
        assert_eq!(finder.order, Order::ASC);
    }
    {
        let mut finder = FindOrder::default();
        let binding = cols!(Table::col_b DESC);
        let ordered = &binding[0];
        assert!(ordered.accept_visitor(&mut finder, &WRITER, &mut ctx, &mut out));
        assert_eq!(finder.order, Order::DESC);
    }
    let mut finder = FindOrder::default();
    assert!(expr!(true).accept_visitor(&mut finder, &WRITER, &mut ctx, &mut out));
    assert!(expr!(Table::col_a).accept_visitor(&mut finder, &WRITER, &mut ctx, &mut out));
    assert!(expr!(!true).accept_visitor(&mut finder, &WRITER, &mut ctx, &mut out));
    assert!(expr!(1 + 2).accept_visitor(&mut finder, &WRITER, &mut ctx, &mut out));
}

#[test]
fn visitor_default_impls() {
    struct Defaults;
    impl ExpressionVisitor for Defaults {}
    let mut visitor = Defaults;
    let mut out = Default::default();
    let mut ctx = Default::default();
    assert!(!expr!(1).accept_visitor(&mut visitor, &WRITER, &mut ctx, &mut out));
    assert!(!expr!(Table::col_a).accept_visitor(&mut visitor, &WRITER, &mut ctx, &mut out));
    assert!(!expr!(1 + 2).accept_visitor(&mut visitor, &WRITER, &mut ctx, &mut out));
    assert!(!expr!(!true).accept_visitor(&mut visitor, &WRITER, &mut ctx, &mut out));
    let binding = cols!(Table::col_a ASC);
    assert!(!binding[0].accept_visitor(&mut visitor, &WRITER, &mut ctx, &mut out));
}

#[test]
fn visitor_delegates_wrappers() {
    let mut out = Default::default();
    let mut ctx = Default::default();
    let arc_true = Arc::new(expr!(true));
    assert!(arc_true.accept_visitor(&mut IsTrue, &WRITER, &mut ctx, &mut out));
    let boxed_true = Box::new(expr!(true));
    assert!(boxed_true.accept_visitor(&mut IsTrue, &WRITER, &mut ctx, &mut out));
    let inner = expr!(true);
    let dyn_ref: &dyn Expression = &inner;
    assert!(dyn_ref.accept_visitor(&mut IsTrue, &WRITER, &mut ctx, &mut out));
    let boxed_arc = Arc::new(expr!(false));
    assert!(boxed_arc.accept_visitor(&mut IsFalse, &WRITER, &mut ctx, &mut out));
}

#[test]
fn visitor_write_list() {
    let mut visitor = WriteInList;
    let mut out = AnyQuery::default();
    let mut ctx = Context::new(Fragment::SqlSelect, false);
    let values: Box<[ValueOwned]> = vec![Value::Int32(Some(3)), Value::Int32(Some(4))].into();
    assert!(visitor.visit_operand(
        &WRITER,
        &mut ctx,
        &mut out,
        &Operand::Variable(Value::List(
            Some(values),
            Box::new(CollectionType {
                element: Value::Int32(None),
                len: 0,
            })
        ))
    ));
    assert_eq!(out.as_str(), "(3,4)");
    assert!(!visitor.visit_operand(&WRITER, &mut ctx, &mut out, &Operand::LitInt(1)));
}

#[test]
fn visitor_write_call() {
    let mut ctx = Context::new(Fragment::SqlSelect, false);
    let mut out = AnyQuery::default();
    assert!(expr!(lower("ABC")).accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
    assert_eq!(out.as_str(), "LOWER('ABC')");

    let mut out = AnyQuery::default();
    assert!(expr!(CURRENT_TIMESTAMP_MS()).accept_visitor(
        &mut WriteCall,
        &WRITER,
        &mut ctx,
        &mut out
    ));
    assert_eq!(out.as_str(), "NOW()");

    let mut out = AnyQuery::default();
    assert!(expr!(CURRENT_TIMESTAMP()).accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
    assert_eq!(out.as_str(), "CURRENT_TIMESTAMP");

    let mut out = AnyQuery::default();
    assert!(expr!(CURRENT_DATE()).accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
    assert_eq!(out.as_str(), "CURRENT_DATE");

    let mut out = AnyQuery::default();
    assert!(expr!(year(ts)).accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
    assert_eq!(out.as_str(), "YEAR(ts)");

    let mut out = AnyQuery::default();
    assert!(expr!(unix_timestamp_ms(ts)).accept_visitor(
        &mut WriteCall,
        &WRITER,
        &mut ctx,
        &mut out
    ));
    assert_eq!(out.as_str(), "UNIX_TIMESTAMP_MS(ts)");

    let mut out = AnyQuery::default();
    assert!(expr!(log(x)).accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
    assert_eq!(out.as_str(), "LN(x)");

    let mut out = AnyQuery::default();
    assert!(expr!(log10(x)).accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
    assert_eq!(out.as_str(), "LOG10(x)");

    let mut out = AnyQuery::default();
    assert!(!expr!(ln(x)).accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
    assert!(out.is_empty());

    let mut out = AnyQuery::default();
    assert!(!WriteCall.visit_operand(
        &WRITER,
        &mut ctx,
        &mut out,
        &Operand::Call("unknown_fn", &[])
    ));
    assert!(out.is_empty());
    assert!(!WriteCall.visit_operand(&WRITER, &mut ctx, &mut out, &Operand::LitInt(1)));
}

#[test]
fn lambda_call_validation() {
    let mut ctx = Context::new(Fragment::SqlSelect, false);

    let mut out = AnyQuery::default();
    assert!(expr!(FILTER(values, |x| x > 0)).accept_visitor(
        &mut WriteCall,
        &WRITER,
        &mut ctx,
        &mut out
    ));
    assert_eq!(out.as_str(), "FILTER(values,x -> x > 0)");

    let mut out = AnyQuery::default();
    assert!(expr!(TRANSFORM(values, |x| x * 2)).accept_visitor(
        &mut WriteCall,
        &WRITER,
        &mut ctx,
        &mut out
    ));
    assert_eq!(out.as_str(), "TRANSFORM(values,x -> x * 2)");

    for invalid in [
        expr!(FILTER()),
        expr!(FILTER(|x| x > 0)),
        expr!(FILTER(values, |x| x > 0, 1)),
        expr!(FILTER(values, 1)),
        expr!(FILTER(|x| x > 0, values)),
        expr!(FILTER(|x| x > 0, |y| y > 0)),
        expr!(TRANSFORM()),
        expr!(TRANSFORM(|x| x * 2)),
        expr!(TRANSFORM(values, |x| x * 2, 1)),
        expr!(TRANSFORM(values, 1)),
        expr!(TRANSFORM(|x| x * 2, values)),
        expr!(TRANSFORM(|x| x * 2, |y| y * 2)),
    ] {
        let mut out = AnyQuery::default();
        assert!(!invalid.accept_visitor(&mut WriteCall, &WRITER, &mut ctx, &mut out));
        assert!(out.is_empty());
    }
}
