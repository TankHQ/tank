#[cfg(test)]
mod tests {
    use quote::ToTokens;
    use rust_decimal::Decimal;
    use std::{borrow::Cow, sync::Arc, time::Duration};
    use tank::{
        AnyQuery, BinaryOp, BinaryOpType, Case, ColumnRef, Context, DefaultValueType, Entity,
        Expression, ExpressionVisitor, FixedDecimal, Fragment, GenericSqlWriter, Interval,
        LiteralValue, OpPrecedence, Operand, Order, Ordered, SqlWriter, UnaryOp, UnaryOpType,
        Value, expr,
    };
    use time::{Date, Month, PrimitiveDateTime, Time, UtcDateTime};
    use uuid::Uuid;

    const WRITER: GenericSqlWriter = GenericSqlWriter {};

    #[test]
    fn tuple_cells_expressions() {
        let tuple = expr!((? + 1, COALESCE(?, "unknown"), if true { 2 } else { 3 }));
        assert!(matches!(tuple, Operand::LitTuple([_, _, _])));
        let mut out = AnyQuery::default();
        tuple.write_query(
            &WRITER,
            &mut Context::fragment(Fragment::SqlInsertIntoValues),
            &mut out,
        );
        assert_eq!(
            out.as_str(),
            "(? + 1,COALESCE(?,'unknown'),CASE WHEN true THEN 2 ELSE 3 END)"
        );

        let mut out = AnyQuery::default();
        expr!((a, b) == [(1, 2), (3, 4)] as IN).write_query(
            &WRITER,
            &mut Context::default(),
            &mut out,
        );
        assert_eq!(out.as_str(), "(a,b) IN ((1,2),(3,4))");

        let mut out = AnyQuery::default();
        expr!([1 + 2, COALESCE(?, 4), (5, 6)]).write_query(
            &WRITER,
            &mut Context::default(),
            &mut out,
        );
        assert_eq!(out.as_str(), "[1 + 2,COALESCE(?,4),(5,6)]");

        let mut out = AnyQuery::default();
        expr!(()).write_query(&WRITER, &mut Context::default(), &mut out);
        assert_eq!(out.as_str(), "()");
        out.clear();
        expr!((?,)).write_query(&WRITER, &mut Context::default(), &mut out);
        assert_eq!(out.as_str(), "(?)");
        out.clear();
        expr!([]).write_query(&WRITER, &mut Context::default(), &mut out);
        assert_eq!(out.as_str(), "[]");
    }

    #[test]
    fn literal_value_visitor() {
        assert_eq!(
            LiteralValue::new(expr!(42)).unwrap(),
            Value::Int128(Some(Box::new(42)))
        );
        assert_eq!(
            LiteralValue::new(expr!("text")).unwrap(),
            Value::Varchar(Some("text".into()))
        );
        assert_eq!(
            LiteralValue::new(expr!(true)).unwrap(),
            Value::Boolean(Some(true))
        );
        assert_eq!(LiteralValue::new(expr!(NULL)).unwrap(), Value::Null);
        assert_eq!(
            LiteralValue::new(expr!(1.5)).unwrap(),
            Value::Float64(Some(1.5))
        );
        let text = String::from("borrowed");
        assert_eq!(
            LiteralValue::new(expr!(#text)).unwrap(),
            Value::Varchar(Some("borrowed".into()))
        );
        assert_eq!(
            LiteralValue::new(Value::Int32(Some(4))).unwrap(),
            Value::Int32(Some(4))
        );
        // Plain Rust values, as passed to `values([[1, 2]])`.
        assert_eq!(LiteralValue::new(7_i32).unwrap(), Value::Int32(Some(7)));
        assert_eq!(
            LiteralValue::new(String::from("s")).unwrap(),
            Value::Varchar(Some("s".into()))
        );
        assert_eq!(
            LiteralValue::new(Some(5_i64)).unwrap(),
            Value::Int64(Some(5))
        );
        assert_eq!(LiteralValue::new(None::<i64>).unwrap(), Value::Int64(None));
        assert_eq!(
            LiteralValue::new(Cow::<Value>::Owned(Value::Boolean(Some(true)))).unwrap(),
            Value::Boolean(Some(true))
        );
        assert!(LiteralValue::new(expr!(?)).is_err());
        assert!(LiteralValue::new(expr!(a)).is_err());
        assert!(LiteralValue::new(expr!(1 + 2)).is_err());
        assert!(LiteralValue::new(expr!((1, 2))).is_err());
    }

    #[test]
    fn simple_expressions() {
        let expr = expr!();
        assert!(matches!(expr, Operand::LitBool(false)));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "false");

        let expr = expr!(1 + 2);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Addition,
                lhs: Operand::LitInt(1),
                rhs: Operand::LitInt(2),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "1 + 2");

        let expr = expr!(5 * 1.2);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Multiplication,
                lhs: Operand::LitInt(5),
                rhs: Operand::LitFloat(1.2),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "5 * 1.2");

        let expr = expr!(true && false);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::And,
                lhs: Operand::LitBool(true),
                rhs: Operand::LitBool(false),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "true AND false");

        let expr = expr!(45 | -90);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::BitwiseOr,
                lhs: Operand::LitInt(45),
                rhs: UnaryOp {
                    op: UnaryOpType::Negative,
                    arg: Operand::LitInt(90),
                },
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "45 | -90");

        let expr = expr!(CAST(true as i32));
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Cast,
                lhs: Operand::LitBool(true),
                rhs: Operand::Type(Value::Int32(..)),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "CAST(true AS INTEGER)");

        let expr = expr!(CAST("1.5" as f64));
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Cast,
                lhs: Operand::LitStr("1.5"),
                rhs: Operand::Type(Value::Float64(..)),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "CAST('1.5' AS DOUBLE)");

        let expr = expr!(["a", "b", "c"]);
        assert!(matches!(expr, Operand::LitList([_, _, _])));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "['a','b','c']");

        let expr = expr!([11, 22, 33][1]);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Indexing,
                lhs: Operand::LitList([_, _, _]),
                rhs: Operand::LitInt(1),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "[11,22,33][1]");

        let expr = expr!("hello" == "hell_" as LIKE);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Like,
                lhs: Operand::LitStr("hello"),
                rhs: Operand::LitStr("hell_"),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "'hello' LIKE 'hell_'");

        let expr = expr!("abc" != "A%" as LIKE);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::NotLike,
                lhs: Operand::LitStr("abc"),
                rhs: Operand::LitStr("A%"),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "'abc' NOT LIKE 'A%'");

        let expr = expr!("log.txt" != "src/**/log.{txt,csv}" as GLOB);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::NotGlob,
                lhs: Operand::LitStr("log.txt"),
                rhs: Operand::LitStr("src/**/log.{txt,csv}"),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "'log.txt' NOT GLOB 'src/**/log.{txt,csv}'");

        let expr = expr!(CAST(true as i32));
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Cast,
                lhs: Operand::LitBool(true),
                rhs: Operand::Type(Value::Int32(..))
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "CAST(true AS INTEGER)");

        let expr = expr!("value" != NULL);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::IsNot,
                lhs: Operand::LitStr("value"),
                rhs: Operand::Null,
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "'value' IS NOT NULL");
    }

    #[test]
    fn asterisk_expressions() {
        let expr = expr!(COUNT(*));
        assert!(matches!(expr, Operand::Call("COUNT", _)));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "COUNT(*)");

        #[derive(Entity)]
        struct ATable {
            #[tank(name = "my_column")]
            a_column: u8,
        }
        let expr = expr!(SUM(ATable::a_column));
        assert!(matches!(expr, Operand::Call("SUM", _)));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), r#"SUM("my_column")"#);
    }

    #[test]
    fn in_with_collections() {
        let ids = [1, 2, 3, 4, 5];
        let expr = expr!(col == #ids as IN);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::In,
                lhs: Operand::LitIdent("col"),
                rhs: Operand::Variable(Value::Array(Some(..), ..)),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "col IN (1,2,3,4,5)");

        let names = vec!["Alice", "Bob"];
        let expr = expr!(col != #names as IN);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::NotIn,
                lhs: Operand::LitIdent("col"),
                rhs: Operand::Variable(Value::List(Some(..), ..)),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "col NOT IN ('Alice','Bob')");

        let expr = expr!(col == (1, 3, 5) as IN);
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "col IN (1,3,5)");
    }

    #[test]
    fn question_mark_expressions() {
        let expr = expr!(alpha == ? && bravo > ?);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::And,
                lhs: BinaryOp {
                    op: BinaryOpType::Equal,
                    lhs: Operand::LitIdent("alpha"),
                    rhs: Operand::QuestionMark,
                },
                rhs: BinaryOp {
                    op: BinaryOpType::Greater,
                    lhs: Operand::LitIdent("bravo"),
                    rhs: Operand::QuestionMark,
                },
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(&WRITER, &mut Context::qualify(true), &mut query);
        assert_eq!(query.as_str(), "alpha = ? AND bravo > ?");

        #[derive(Entity)]
        struct SomeTable {
            #[tank(name = "the_column")]
            some_column: Cow<'static, str>,
        }
        let expr = expr!(SomeTable::some_column != ? as LIKE);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::NotLike,
                lhs: ColumnRef {
                    name: Cow::Borrowed("the_column"),
                    table: Cow::Borrowed("some_table"),
                    schema: Cow::Borrowed(""),
                },
                rhs: Operand::QuestionMark,
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(&WRITER, &mut Context::qualify(true), &mut query);
        assert_eq!(query.as_str(), r#""some_table"."the_column" NOT LIKE ?"#);
    }

    #[test]
    fn complex_expressions() {
        let expr = expr!(90.5 - -0.54 * 2 < 7 / 2);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Less,
                lhs: BinaryOp {
                    op: BinaryOpType::Subtraction,
                    lhs: Operand::LitFloat(90.5),
                    rhs: BinaryOp {
                        op: BinaryOpType::Multiplication,
                        lhs: UnaryOp {
                            op: UnaryOpType::Negative,
                            arg: Operand::LitFloat(0.54),
                        },
                        rhs: Operand::LitInt(2),
                    },
                },
                rhs: BinaryOp {
                    op: BinaryOpType::Division,
                    lhs: Operand::LitInt(7),
                    rhs: Operand::LitInt(2),
                },
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "90.5 - -0.54 * 2 < 7 / 2");

        let expr = expr!((2 + 3) * (4 - 1) >> 1 & (8 | 3));
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::BitwiseAnd,
                lhs: BinaryOp {
                    op: BinaryOpType::ShiftRight,
                    lhs: BinaryOp {
                        op: BinaryOpType::Multiplication,
                        lhs: BinaryOp {
                            op: BinaryOpType::Addition,
                            lhs: Operand::LitInt(2),
                            rhs: Operand::LitInt(3),
                        },
                        rhs: BinaryOp {
                            op: BinaryOpType::Subtraction,
                            lhs: Operand::LitInt(4),
                            rhs: Operand::LitInt(1),
                        },
                    },
                    rhs: Operand::LitInt(1),
                },
                rhs: BinaryOp {
                    op: BinaryOpType::BitwiseOr,
                    lhs: Operand::LitInt(8),
                    rhs: Operand::LitInt(3),
                },
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "(2 + 3) * (4 - 1) >> 1 & (8 | 3)");

        let expr = expr!(-(-PI) + 2 * (5 % (2 + 1)) == 7 && !(4 < 2));
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::And,
                lhs: BinaryOp {
                    op: BinaryOpType::Equal,
                    lhs: BinaryOp {
                        op: BinaryOpType::Addition,
                        lhs: UnaryOp {
                            op: UnaryOpType::Negative,
                            arg: UnaryOp {
                                op: UnaryOpType::Negative,
                                arg: Operand::LitIdent("PI"),
                            },
                        },
                        rhs: BinaryOp {
                            op: BinaryOpType::Multiplication,
                            lhs: Operand::LitInt(2),
                            rhs: BinaryOp {
                                op: BinaryOpType::Remainder,
                                lhs: Operand::LitInt(5),
                                rhs: BinaryOp {
                                    op: BinaryOpType::Addition,
                                    lhs: Operand::LitInt(2),
                                    rhs: Operand::LitInt(1),
                                },
                            },
                        },
                    },
                    rhs: Operand::LitInt(7),
                },
                rhs: UnaryOp {
                    op: UnaryOpType::Not,
                    arg: BinaryOp {
                        op: BinaryOpType::Less,
                        lhs: Operand::LitInt(4),
                        rhs: Operand::LitInt(2),
                    },
                },
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(
            query.as_str(),
            "-(-PI) + 2 * (5 % (2 + 1)) = 7 AND NOT 4 < 2"
        );
    }

    #[test]
    fn variable_expressions() {
        let one = 1;
        let three = 3;
        let expr = expr!(#one + 2 == #three);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Equal,
                lhs: BinaryOp {
                    op: BinaryOpType::Addition,
                    lhs: Operand::Variable(Value::Int32(Some(1))),
                    rhs: Operand::LitInt(2),
                },
                rhs: Operand::Variable(Value::Int32(Some(3))),
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "1 + 2 = 3");

        let vec = vec![-1, -2, -3, -4];
        let index = 2;
        let expr = expr!(#vec[#index + 1] + 60);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Addition,
                lhs: BinaryOp {
                    op: BinaryOpType::Indexing,
                    lhs: Operand::Variable(Value::List(Some(ref vec), ..)),
                    rhs: BinaryOp {
                        op: BinaryOpType::Addition,
                        lhs: Operand::Variable(Value::Int32(Some(2))),
                        rhs: Operand::LitInt(1),
                    },
                },
                rhs: Operand::LitInt(60),
            } if **vec == [
                Value::Int32(Some(-1)),
                Value::Int32(Some(-2)),
                Value::Int32(Some(-3)),
                Value::Int32(Some(-4)),
            ]
        ));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "[-1,-2,-3,-4][2 + 1] + 60");
    }

    #[test]
    fn column_expressions() {
        #[derive(Entity)]
        #[tank(name = "the_table")]
        struct MyEntity {
            _first: i128,
            _second: String,
            _third: Vec<f64>,
        }
        assert!(MyEntity::columns()[0].precedence(&WRITER) > 0); // For coverage purpose

        let expr = expr!(MyEntity::_first + 2);
        {
            let mut query = AnyQuery::default();
            expr.write_query(
                &WRITER,
                &mut Context::new(Fragment::SqlSelect, false),
                &mut query,
            );
            assert_eq!(query.as_str(), r#""first" + 2"#);
        }
        {
            let mut query = AnyQuery::default();
            expr.write_query(&WRITER, &mut Context::qualify(true), &mut query);
            assert_eq!(query.as_str(), r#""the_table"."first" + 2"#);
        }
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::Addition,
                lhs: ColumnRef {
                    name: Cow::Borrowed("first"),
                    table: Cow::Borrowed("the_table"),
                    schema: Cow::Borrowed(""),
                },
                rhs: Operand::LitInt(2),
            }
        ));

        let expr = expr!(MyEntity::_first != NULL);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::IsNot,
                lhs: ColumnRef {
                    name: Cow::Borrowed("first"),
                    table: Cow::Borrowed("the_table"),
                    schema: Cow::Borrowed(""),
                },
                rhs: Operand::Null,
            }
        ));

        let expr =
            expr!(CAST(MyEntity::_first as String) == MyEntity::_second && MyEntity::_first > 0);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::And,
                lhs: BinaryOp {
                    op: BinaryOpType::Equal,
                    lhs: BinaryOp {
                        op: BinaryOpType::Cast,
                        lhs: ColumnRef {
                            name: Cow::Borrowed("first"),
                            table: Cow::Borrowed("the_table"),
                            schema: Cow::Borrowed(""),
                        },
                        rhs: Operand::Type(Value::Varchar(None)),
                    },
                    rhs: ColumnRef {
                        name: Cow::Borrowed("second"),
                        table: Cow::Borrowed("the_table"),
                        schema: Cow::Borrowed(""),
                    },
                },
                rhs: BinaryOp {
                    op: BinaryOpType::Greater,
                    lhs: ColumnRef {
                        name: Cow::Borrowed("first"),
                        table: Cow::Borrowed("the_table"),
                        schema: Cow::Borrowed(""),
                    },
                    rhs: Operand::LitInt(0),
                },
            }
        ));
        let mut query = AnyQuery::default();
        expr.write_query(&WRITER, &mut Context::qualify(true), &mut query);
        assert_eq!(
            query.as_str(),
            r#"CAST("the_table"."first" AS TEXT) = "the_table"."second" AND "the_table"."first" > 0"#
        );
    }

    #[test]
    fn op_precedence() {
        assert!(().precedence(&WRITER) > 1000);
        assert!(true.precedence(&WRITER) > 1000);
        assert!("hello".precedence(&WRITER) > 1000);
        assert!(Value::Int32(Some(1)).precedence(&WRITER) > 1000);
        assert!((&Operand::Asterisk).precedence(&WRITER) > 1000);
        assert!(
            BinaryOpType::Multiplication.precedence(&WRITER)
                > BinaryOpType::Addition.precedence(&WRITER)
        );
        assert!(
            BinaryOpType::Multiplication.precedence(&WRITER)
                > BinaryOpType::Subtraction.precedence(&WRITER)
        );
        assert!(
            BinaryOpType::Division.precedence(&WRITER) > BinaryOpType::Addition.precedence(&WRITER)
        );
        assert!(
            BinaryOpType::Division.precedence(&WRITER)
                > BinaryOpType::Subtraction.precedence(&WRITER)
        );
        assert!(BinaryOpType::And.precedence(&WRITER) > BinaryOpType::Or.precedence(&WRITER));
        assert!(
            Operand::Lambda(&["x"], &Operand::LitInt(1)).precedence(&WRITER)
                < BinaryOpType::Or.precedence(&WRITER)
        );

        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelectWhere, false);
        (BinaryOp {
            op: BinaryOpType::Equal,
            lhs: ColumnRef::new("name"),
            rhs: "batch_size_fail_threshold_in_kb",
        })
        .write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "\"name\" = 'batch_size_fail_threshold_in_kb'");
    }

    #[test]
    fn operand_equality() {
        assert_eq!(Operand::LitBool(true), Operand::LitBool(true));
        assert_ne!(Operand::LitBool(true), Operand::LitBool(false));
        assert_eq!(Operand::LitFloat(1.5), Operand::LitFloat(1.5));
        assert_eq!(Operand::LitIdent("a"), Operand::LitIdent("a"));
        assert_ne!(Operand::LitIdent("a"), Operand::LitIdent("b"));
        assert_eq!(
            Operand::LitField(&["a", "b"]),
            Operand::LitField(&["a", "b"])
        );
        assert_eq!(Operand::LitInt(42), Operand::LitInt(42));
        assert_eq!(Operand::LitStr("x"), Operand::LitStr("x"));
        assert_eq!(Operand::Asterisk, Operand::Asterisk);
        assert_eq!(Operand::QuestionMark, Operand::QuestionMark);
        assert_eq!(
            Operand::Type(Value::Int32(None)),
            Operand::Type(Value::Int32(None))
        );
        assert_eq!(
            Operand::Variable(Value::Int32(Some(1))),
            Operand::Variable(Value::Int32(Some(1)))
        );
        assert_ne!(Operand::Asterisk, Operand::QuestionMark);
        assert_ne!(Operand::LitBool(true), Operand::LitBool(false));
        assert_ne!(Operand::LitBool(true), Operand::LitInt(1));
        assert_ne!(Operand::LitInt(0), Operand::LitInt(1));
        assert_ne!(
            Operand::Lambda(&["x"], &Operand::LitInt(1)),
            Operand::Lambda(&["x"], &Operand::LitInt(1))
        );
    }

    #[test]
    fn scalar_expression_impls() {
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        let mut out = AnyQuery::default();
        ().write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "");
        let mut out = AnyQuery::default();
        true.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "true");
        let mut out = AnyQuery::default();
        "hello".write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "'hello'");
        let mut out = AnyQuery::default();
        Value::Int32(Some(42)).write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "42");
    }

    #[test]
    fn expression_as_identifier() {
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        let ident = Operand::LitIdent("my_col").as_identifier(&mut ctx);
        assert_eq!(ident, "my_col");
    }

    #[test]
    fn expression_ref_delegation() {
        let op = Operand::LitInt(99);
        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        // &T delegates to T
        (&op).write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "99");
        let ident = (&&op).as_identifier(&mut ctx);
        assert_eq!(ident, "99");
    }

    #[test]
    fn default_value_type() {
        // None
        let dvt = DefaultValueType::None;
        assert!(!dvt.is_set());
        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        dvt.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "");
        assert_eq!(dvt.precedence(&WRITER), ().precedence(&WRITER));

        // From Value
        let dvt: DefaultValueType = Value::Int64(Some(10)).into();
        assert!(dvt.is_set());
        let mut out = AnyQuery::default();
        dvt.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "10");
        assert_eq!(
            dvt.precedence(&WRITER),
            Value::Int64(Some(10)).precedence(&WRITER)
        );

        // From bool
        let dvt: DefaultValueType = true.into();
        assert!(dvt.is_set());

        // From &str
        let dvt: DefaultValueType = "default_val".into();
        assert!(dvt.is_set());

        // From i64
        let dvt: DefaultValueType = 42i64.into();
        assert!(dvt.is_set());
    }

    #[test]
    fn unary_op_expression() {
        let expr = expr!(-42);
        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        expr.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "-42");
        // precedence
        let _p = expr.precedence(&WRITER);

        let expr = expr!(!true);
        let mut out = AnyQuery::default();
        expr.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "NOT true");

        let mut out = AnyQuery::default();
        (UnaryOp {
            op: UnaryOpType::Not,
            arg: true,
        })
        .write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "NOT true");

        let mut out = AnyQuery::default();
        (UnaryOp {
            op: UnaryOpType::Not,
            arg: BinaryOp {
                op: BinaryOpType::Or,
                lhs: true,
                rhs: false,
            },
        })
        .write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "NOT (true OR false)");
    }

    #[test]
    fn binary_op_identifier() {
        let ident = expr!(my_col as my_alias).as_identifier(&mut Default::default());
        assert_eq!(ident, "my_alias");
        let ident = expr!(1 + 2).as_identifier(&mut Default::default());
        assert_eq!(ident, "1 + 2");
    }

    #[test]
    fn ordered_expression() {
        let ordered = Ordered {
            expression: Operand::LitInt(1),
            order: Order::ASC,
        };
        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        ordered.write_query(&WRITER, &mut ctx, &mut out);
        let p = ordered.precedence(&WRITER);
        assert_eq!(p, Operand::LitInt(1).precedence(&WRITER));

        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelectOrderBy, false);
        (Ordered {
            expression: Operand::LitIdent("c"),
            order: Order::DESC,
        })
        .write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "c DESC");
    }

    #[test]
    fn dyn_expression_ref() {
        let op = Operand::LitStr("test");
        let dyn_ref: &dyn Expression = &op;
        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        dyn_ref.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "'test'");
        let ident = (&dyn_ref).as_identifier(&mut ctx);
        assert_eq!(ident, "'test'");
        assert_eq!((&dyn_ref).precedence(&WRITER), 1_000_000);
    }

    #[test]
    fn binary_op_tokens() {
        assert_eq!(
            BinaryOpType::Addition.to_token_stream().to_string(),
            ":: tank :: BinaryOpType :: \"Addition\""
        );
        assert_eq!(
            BinaryOpType::Alias.to_token_stream().to_string(),
            ":: tank :: BinaryOpType :: \"Alias\""
        );
    }

    #[test]
    fn current_timestamp_ms() {
        let expr = expr!(CURRENT_TIMESTAMP_MS());
        assert!(matches!(expr, Operand::Call("CURRENT_TIMESTAMP_MS", [])));
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "NOW()");

        let expr = expr!(col > CURRENT_TIMESTAMP_MS() - 1000);
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "col > NOW() - 1000");

        let expr = expr!(current_timestamp_ms());
        let mut query = AnyQuery::default();
        expr.write_query(
            &WRITER,
            &mut Context::new(Fragment::SqlSelect, false),
            &mut query,
        );
        assert_eq!(query.as_str(), "NOW()");
    }

    #[test]
    fn value_visitor_precedence() {
        struct Count;
        impl ExpressionVisitor for Count {
            fn visit_operand(
                &mut self,
                _w: &dyn SqlWriter,
                _c: &mut Context,
                _o: &mut AnyQuery,
                _v: &Operand,
            ) -> bool {
                true
            }
        }
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        let none = DefaultValueType::None;
        assert!(!none.accept_visitor(&mut Count, &WRITER, &mut ctx, &mut AnyQuery::default()));
        let value: DefaultValueType = Value::Int32(Some(5)).into();
        assert!(value.accept_visitor(&mut Count, &WRITER, &mut ctx, &mut AnyQuery::default()));

        let f: DefaultValueType = 1.5_f64.into();
        assert!(f.is_set());
        let c: DefaultValueType = 'x'.into();
        assert!(c.is_set());

        let expr_variant = DefaultValueType::Expression(Arc::new(Value::Int64(Some(3))));
        assert!(expr_variant.accept_visitor(
            &mut Count,
            &WRITER,
            &mut ctx,
            &mut AnyQuery::default()
        ));
        assert_eq!(
            expr_variant.precedence(&WRITER),
            Value::Int64(Some(3)).precedence(&WRITER)
        );
        let mut out = AnyQuery::default();
        expr_variant.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "3");
        assert!(format!("{expr_variant:?}").contains("Expression"));
    }

    #[test]
    fn operand_debug() {
        assert_eq!(format!("{:?}", Operand::Null), "Null");
        assert_eq!(format!("{:?}", Operand::LitBool(true)), "LitBool(true)");
        assert_eq!(format!("{:?}", Operand::LitInt(3)), "LitInt(3)");
        assert_eq!(format!("{:?}", Operand::LitFloat(1.5)), "LitFloat(1.5)");
        assert_eq!(format!("{:?}", Operand::LitStr("s")), "LitStr(\"s\")");
        assert_eq!(format!("{:?}", Operand::LitIdent("i")), "LitIdent(\"i\")");
        assert!(format!("{:?}", Operand::LitField(&["a", "b"])).starts_with("LitField"));
        assert!(format!("{:?}", Operand::LitList(&[])).starts_with("LitList"));
        assert!(format!("{:?}", Operand::LitTuple(&[])).starts_with("LitTuple"));
        assert!(format!("{:?}", Operand::Type(Value::Int32(None))).starts_with("Type"));
        assert!(format!("{:?}", Operand::Variable(Value::Int32(Some(1)))).starts_with("Variable"));
        assert!(format!("{:?}", Operand::Value(&Value::Null)).starts_with("Value"));
        assert_eq!(
            format!("{:?}", Operand::Call("F", &[])),
            "Call(\"F\", \"..\")"
        );
        assert_eq!(
            format!("{:?}", Operand::Lambda(&["x"], &Operand::LitInt(1))),
            "Lambda([\"x\"], \"..\")"
        );
        assert_eq!(format!("{:?}", Operand::Asterisk), "Asterisk");
        assert_eq!(format!("{:?}", Operand::QuestionMark), "QuestionMark");
    }

    #[test]
    fn ordered_tokens_rendering() {
        assert_eq!(
            Order::ASC.to_token_stream().to_string(),
            ":: tank :: Order :: ASC"
        );
        assert_eq!(
            Order::DESC.to_token_stream().to_string(),
            ":: tank :: Order :: DESC"
        );

        let ordered = Ordered {
            expression: Operand::LitIdent("c"),
            order: Order::DESC,
        };
        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelectOrderBy, false);
        ordered.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "c DESC");

        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        ordered.write_query(&WRITER, &mut ctx, &mut out);
        assert_eq!(out.as_str(), "c");
    }

    #[test]
    fn wrapper_expression_precedence() {
        assert_eq!(String::from("x").precedence(&WRITER), 1_000_000);
        let cow: Cow<'static, str> = Cow::Borrowed("x");
        assert_eq!(cow.precedence(&WRITER), 1_000_000);
        let blob: Box<[u8]> = vec![1].into();
        assert_eq!(blob.precedence(&WRITER), 1_000_000);
        assert_eq!(serde_json::json!({"a": 1}).precedence(&WRITER), 1_000_000);
        let fd: FixedDecimal<10, 2> = Decimal::new(1, 0).into();
        assert_eq!(fd.precedence(&WRITER), 1_000_000);
        assert_eq!(Arc::new(1_i32).precedence(&WRITER), 1_000_000);
        assert_eq!(Box::new(1_i32).precedence(&WRITER), 1_000_000);
        let sum = BinaryOp {
            op: BinaryOpType::Addition,
            lhs: 1_i32,
            rhs: 2_i32,
        };
        assert_eq!(
            Box::new(&sum).precedence(&WRITER),
            BinaryOpType::Addition.precedence(&WRITER)
        );
        assert_eq!(
            Arc::new(&sum).precedence(&WRITER),
            BinaryOpType::Addition.precedence(&WRITER)
        );
        assert_eq!(Some(1_i32).precedence(&WRITER), 1_000_000);
        assert_eq!(Option::<i32>::None.precedence(&WRITER), 1_000_000);
        let op = Operand::LitInt(1);
        assert_eq!((&&op).precedence(&WRITER), op.precedence(&WRITER));
        let dyn_ref: &dyn Expression = &op;
        assert_eq!((&dyn_ref).precedence(&WRITER), op.precedence(&WRITER));
    }

    #[test]
    fn scalar_expression_dialects() {
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        let mut render = |e: &dyn Expression| {
            let mut out = AnyQuery::default();
            e.write_query(&WRITER, &mut ctx, &mut out);
            out.as_str().into_owned()
        };

        assert_eq!(render(&1_i8), "1");
        assert_eq!(render(&2_i64), "2");
        assert_eq!(render(&3_u32), "3");
        assert_eq!(render(&4_u64), "4");
        assert_eq!(render(&1.5_f32), "1.5");
        assert_eq!(render(&2.5_f64), "2.5");
        assert_eq!(render(&'z'), "'z'");
        assert_eq!(
            render(&Uuid::nil()),
            "'00000000-0000-0000-0000-000000000000'"
        );
        assert_eq!(render(&Decimal::new(1250, 2)), "12.50");
        assert!(render(&Interval::from_days(1)).contains("INTERVAL"));
        assert!(render(&Duration::from_secs(60)).contains("INTERVAL"));
        assert!(render(&time::Duration::seconds(60)).contains("INTERVAL"));

        let date = Date::from_calendar_date(2025, Month::June, 15).unwrap();
        let time = Time::from_hms(10, 30, 0).unwrap();
        let pdt = PrimitiveDateTime::new(date, time);
        let odt = pdt.assume_utc();
        assert!(render(&date).contains("2025-06-15"));
        assert!(render(&time).contains("10:30"));
        assert!(render(&pdt).contains("2025-06-15"));
        assert!(render(&odt).contains("2025-06-15"));
        let utc = UtcDateTime::new(pdt.date(), pdt.time());
        assert!(render(&utc).contains("2025-06-15"));

        assert_eq!(render(&String::from("hi")), "'hi'");
        let cow: Cow<'static, str> = Cow::Borrowed("yo");
        assert_eq!(render(&cow), "'yo'");

        let blob: Box<[u8]> = vec![0xDE, 0xAD].into();
        let b = render(&blob);
        assert!(b.contains("DE") && b.contains("AD"), "{b}");
        let json = serde_json::json!({"a": 1});
        assert!(render(&json).contains("a"));

        let fd: FixedDecimal<10, 2> = Decimal::new(1250, 2).into();
        assert_eq!(render(&fd), "12.50");
        let arc = Arc::new(7_i32);
        assert_eq!(render(&arc), "7");
        let boxed = Box::new(8_i32);
        assert_eq!(render(&boxed), "8");
        let some: Option<i32> = Some(9);
        assert_eq!(render(&some), "9");
        let none: Option<i32> = None;
        let _ = render(&none);
    }

    #[test]
    fn unary_ordered_visitors() {
        struct Recorder {
            saw_unary: bool,
            saw_ordered: bool,
            saw_case: bool,
        }
        impl ExpressionVisitor for Recorder {
            fn visit_unary_op(
                &mut self,
                _w: &dyn SqlWriter,
                _c: &mut Context,
                _o: &mut AnyQuery,
                _v: &UnaryOp<&dyn Expression>,
            ) -> bool {
                self.saw_unary = true;
                true
            }
            fn visit_ordered(
                &mut self,
                _w: &dyn SqlWriter,
                _c: &mut Context,
                _o: &mut AnyQuery,
                _v: &Ordered<&dyn Expression>,
            ) -> bool {
                self.saw_ordered = true;
                true
            }
            fn visit_case(
                &mut self,
                _w: &dyn SqlWriter,
                _c: &mut Context,
                _o: &mut AnyQuery,
                _v: &Case,
            ) -> bool {
                self.saw_case = true;
                true
            }
        }
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        let unary = expr!(!true);
        let ordered = Ordered {
            expression: Operand::LitInt(1),
            order: Order::DESC,
        };

        let mut rec = Recorder {
            saw_unary: false,
            saw_ordered: false,
            saw_case: false,
        };
        assert!(unary.accept_visitor(&mut rec, &WRITER, &mut ctx, &mut AnyQuery::default()));
        assert!(rec.saw_unary);

        let mut rec = Recorder {
            saw_unary: false,
            saw_ordered: false,
            saw_case: false,
        };
        assert!(ordered.accept_visitor(&mut rec, &WRITER, &mut ctx, &mut AnyQuery::default()));
        assert!(rec.saw_ordered);

        let case = expr!(if true { 1 } else { 2 });
        assert!(case.accept_visitor(&mut rec, &WRITER, &mut ctx, &mut AnyQuery::default()));
        assert!(rec.saw_case && !rec.saw_unary);
    }

    #[test]
    fn utc_datetime_expression() {
        let pdt = PrimitiveDateTime::new(
            Date::from_calendar_date(2025, Month::June, 15).unwrap(),
            Time::from_hms(10, 30, 0).unwrap(),
        );
        let utc = UtcDateTime::new(pdt.date(), pdt.time());
        let mut out = AnyQuery::default();
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        utc.write_query(&WRITER, &mut ctx, &mut out);
        assert!(out.as_str().contains("2025-06-15"));
        assert_eq!(utc.precedence(&WRITER), 1_000_000);
    }

    #[test]
    fn wrapper_expression_visitor() {
        struct Always;
        impl ExpressionVisitor for Always {
            fn visit_operand(
                &mut self,
                _w: &dyn SqlWriter,
                _c: &mut Context,
                _o: &mut AnyQuery,
                _v: &Operand,
            ) -> bool {
                true
            }
        }
        let mut ctx = Context::new(Fragment::SqlSelect, false);
        let base = expr!(1);

        assert!((&&base).accept_visitor(&mut Always, &WRITER, &mut ctx, &mut AnyQuery::default()));
        let dyn_ref: &dyn Expression = &base;
        assert!(dyn_ref.accept_visitor(&mut Always, &WRITER, &mut ctx, &mut AnyQuery::default()));
        let arc = Arc::new(expr!(1));
        assert!(arc.accept_visitor(&mut Always, &WRITER, &mut ctx, &mut AnyQuery::default()));
        let boxed = Box::new(expr!(1));
        assert!(boxed.accept_visitor(&mut Always, &WRITER, &mut ctx, &mut AnyQuery::default()));
        assert!(true.accept_visitor(&mut Always, &WRITER, &mut ctx, &mut AnyQuery::default()));
        assert!("x".accept_visitor(&mut Always, &WRITER, &mut ctx, &mut AnyQuery::default()));

        let as_dyn: &dyn Expression = (&base).into();
        assert_eq!(as_dyn.precedence(&WRITER), base.precedence(&WRITER));
        assert_eq!((&base).as_identifier(&mut ctx), "1");
    }

    #[test]
    fn lambda_expressions() {
        #[derive(Entity)]
        struct Item {
            values: Vec<i32>,
            factor: i32,
        }

        let render = |expression: &dyn Expression| {
            let mut out = AnyQuery::default();
            expression.write_query(
                &WRITER,
                &mut Context::new(Fragment::SqlSelect, false),
                &mut out,
            );
            out.as_str().into_owned()
        };

        let single = expr!(|x| x > 0);
        assert!(matches!(single, Operand::Lambda(["x"], _)));
        assert_eq!(render(&single), "x -> x > 0");

        let multi = expr!(|x, y| x + y);
        assert!(matches!(multi, Operand::Lambda(["x", "y"], _)));
        assert_eq!(render(&multi), "(x, y) -> x + y");

        let empty = expr!(|| 1);
        assert!(matches!(empty, Operand::Lambda([], _)));
        assert_eq!(render(&empty), "() -> 1");

        let wild = expr!(|x, _| x * 2);
        assert!(matches!(wild, Operand::Lambda(["x", "_"], _)));
        assert_eq!(render(&wild), "(x, _) -> x * 2");

        assert_eq!(render(&expr!(|x| { x + 1 })), "x -> x + 1");

        let threshold = 5;
        let filtered = expr!(FILTER(Item::values, |x| x > #threshold && x < 20));
        assert_eq!(
            render(&filtered),
            r#"FILTER("values",x -> x > 5 AND x < 20)"#
        );

        let transformed = expr!(TRANSFORM(Item::values, |x, i| x * Item::factor + i));
        assert_eq!(
            render(&transformed),
            r#"TRANSFORM("values",(x, i) -> x * "factor" + i)"#
        );

        assert_eq!(
            render(&expr!(FILTER(Item::values, |x| x > ?))),
            r#"FILTER("values",x -> x > ?)"#
        );

        assert_eq!(
            render(&expr!(TRANSFORM(Item::values, |x| if x > 0 {
                x
            } else {
                0
            }))),
            r#"TRANSFORM("values",x -> CASE WHEN x > 0 THEN x ELSE 0 END)"#
        );

        assert_eq!(render(&expr!(|x| |y| x + y)), "x -> y -> x + y");
        assert_eq!(
            render(&expr!((|x| x > 0) as pred)),
            r#"(x -> x > 0) AS "pred""#
        );
    }

    #[test]
    fn json_access() {
        #[derive(Entity)]
        #[tank(name = "docs")]
        struct Doc {
            id: i32,
            data: serde_json::Value,
        }

        let render = |e: &dyn Expression| {
            let mut out = AnyQuery::default();
            e.write_query(
                &WRITER,
                &mut Context::new(Fragment::SqlSelect, false),
                &mut out,
            );
            out.as_str().into_owned()
        };

        let simple = expr!(Doc::data ->> "name" == "tank");
        assert!(matches!(
            simple,
            BinaryOp {
                op: BinaryOpType::Equal,
                lhs: BinaryOp {
                    op: BinaryOpType::JsonAccessText,
                    lhs: ColumnRef {
                        name: Cow::Borrowed("data"),
                        ..
                    },
                    rhs: Operand::LitStr("name"),
                },
                rhs: Operand::LitStr("tank"),
            }
        ));
        assert_eq!(render(&simple), r#""data" ->> 'name' = 'tank'"#);

        let chained = expr!(Doc::data -> "nested" -> "numbers" ->> 0);
        assert_eq!(render(&chained), r#""data" -> 'nested' -> 'numbers' ->> 0"#);

        let tight = expr!(Doc::data->"a"->>0);
        assert_eq!(render(&tight), r#""data" -> 'a' ->> 0"#);

        let key = "field";
        assert_eq!(
            render(&expr!(Doc::data ->> #key == ?)),
            r#""data" ->> 'field' = ?"#
        );
        assert_eq!(
            render(&expr!(Doc::data ->> ? == "v")),
            r#""data" ->> ? = 'v'"#
        );
        assert_eq!(
            render(&expr!(CAST(Doc::data -> "nested" ->> "n" as i32) > 5)),
            r#"CAST("data" -> 'nested' ->> 'n' AS INTEGER) > 5"#
        );
        assert_eq!(
            render(&expr!(Doc::data ->> "name" == "ta%" as LIKE)),
            r#""data" ->> 'name' LIKE 'ta%'"#
        );
        assert_eq!(
            render(&expr!(Doc::data -> "missing" == NULL)),
            r#""data" -> 'missing' IS NULL"#
        );
        assert_eq!(
            render(&expr!((Doc::data ->> "n") + 1)),
            r#"("data" ->> 'n') + 1"#
        );
        assert_eq!(
            render(&expr!(Doc::data ->> "n" + 1)),
            r#"("data" ->> 'n') + 1"#
        );
        assert_eq!(
            render(&expr!(Doc::data ->> "name" as name)),
            r#"("data" ->> 'name') AS "name""#
        );
        assert_eq!(
            render(&expr!(Doc::data -> "arr" ->> -1)),
            r#""data" -> 'arr' ->> -1"#
        );
        assert_eq!(render(&expr!(Doc::id - 1 > 0)), r#""id" - 1 > 0"#);
    }

    #[test]
    fn field_access() {
        #[derive(Entity)]
        #[tank(name = "users")]
        struct User {
            id: i32,
            info: String,
        }

        let render = |e: &dyn Expression, qualify: bool| {
            let mut out = AnyQuery::default();
            e.write_query(
                &WRITER,
                &mut Context::new(Fragment::SqlSelect, qualify),
                &mut out,
            );
            out.as_str().into_owned()
        };

        let expr = expr!(User::info.age >= 30);
        assert!(matches!(
            expr,
            BinaryOp {
                op: BinaryOpType::GreaterEqual,
                lhs: BinaryOp {
                    op: BinaryOpType::FieldAccess,
                    lhs: ColumnRef {
                        name: Cow::Borrowed("info"),
                        ..
                    },
                    rhs: Operand::LitIdent("age"),
                },
                rhs: Operand::LitInt(30),
            }
        ));
        assert_eq!(render(&expr, false), r#""info"."age" >= 30"#);
        assert_eq!(render(&expr, true), r#""users"."info"."age" >= 30"#);
        assert_eq!(
            render(&expr!(User::info.meta.priority == 1), false),
            r#""info"."meta"."priority" = 1"#
        );
        // Single-identifier dot chains still produce `LitField` for aliases and raw identifiers.
        assert!(matches!(expr!(u.age), Operand::LitField(["u", "age"])));
    }
}
