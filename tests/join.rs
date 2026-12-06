#[cfg(test)]
mod tests {
    use quote::ToTokens;
    use std::borrow::Cow;
    use syn::parse_str;
    use tank::{
        AnyQuery, BinaryOp, BinaryOpType, ColumnRef, Dataset, Entity, GenericSqlWriter, Join,
        JoinType, Operand, TableRef, join,
    };

    const WRITER: GenericSqlWriter = GenericSqlWriter {};

    #[derive(Entity)]
    #[tank(schema = "my_data")]
    struct Alpha {
        _a: u32,
        _b: String,
    }
    #[derive(Entity)]
    struct Bravo {
        _first: u32,
        _second: String,
    }

    #[test]
    fn join_simple() {
        let join = join!(Alpha AA JOIN crate::tests::Bravo BB ON AA.a == BB.first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Default,
                lhs: TableRef {
                    name: Cow::Borrowed("alpha"),
                    schema: Cow::Borrowed("my_data"),
                    alias: Cow::Borrowed("AA"),
                    ..
                },
                rhs: TableRef {
                    name: Cow::Borrowed("bravo"),
                    schema: Cow::Borrowed(""),
                    alias: Cow::Borrowed("BB"),
                    ..
                },
                on: Some(BinaryOp {
                    op: BinaryOpType::Equal,
                    lhs: Operand::LitField(["AA", "a"]),
                    rhs: Operand::LitField(["BB", "first"]),
                    ..
                }),
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" AA JOIN "bravo" BB ON AA.a = BB.first"#
        );
        assert!(join.qualified_columns());
        assert!((&join as &dyn Dataset).qualified_columns());

        let join = join!(Alpha INNER JOIN Bravo ON Alpha::_a == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Inner,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" INNER JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."first""#
        );

        let join = join!(Alpha INNER JOIN Bravo ON Alpha::_b ->> "id" == Bravo::_second);
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" INNER JOIN "bravo" ON "my_data"."alpha"."b" ->> 'id' = "bravo"."second""#
        );

        let join = join!(Alpha FULL OUTER JOIN Bravo ON Alpha::_a == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Outer,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" OUTER JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."first""#
        );

        let join = join!(Alpha OUTER JOIN Bravo ON Alpha::_a == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Outer,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" OUTER JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."first""#
        );

        let join = join!(Alpha LEFT OUTER JOIN Bravo ON Alpha::_a == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Left,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" LEFT JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."first""#
        );

        let join = join!(Alpha LEFT JOIN Bravo ON Alpha::_a == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Left,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" LEFT JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."first""#
        );

        let join = join!(Alpha RIGHT OUTER JOIN Bravo ON Alpha::_a == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Right,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" RIGHT JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."first""#
        );

        let join = join!(Alpha RIGHT JOIN Bravo ON Alpha::_a == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Right,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" RIGHT JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."first""#
        );

        let join = join!(Alpha CROSS JOIN Bravo);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Cross,
                on: None,
                ..
            },
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(query.as_str(), r#""my_data"."alpha" CROSS JOIN "bravo""#);

        let join = join!(Alpha NATURAL JOIN Bravo);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Natural,
                on: None,
                ..
            },
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(query.as_str(), r#""my_data"."alpha" NATURAL JOIN "bravo""#);
    }

    #[test]
    fn join_left_nested() {
        #[derive(Entity)]
        #[tank(name = "another_table")]
        struct Charlie {
            _column: u128,
        }

        let join = join!((Charlie JOIN Alpha ON Charlie::_column < Alpha::_b) JOIN Bravo ON Alpha::_a == Bravo::_second);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Default,
                lhs: Join {
                    join: JoinType::Default,
                    lhs: TableRef {
                        name: Cow::Borrowed("another_table"),
                        ..
                    },
                    rhs: TableRef {
                        name: Cow::Borrowed("alpha"),
                        ..
                    },
                    on: Some(BinaryOp {
                        op: BinaryOpType::Less,
                        lhs: ColumnRef {
                            name: Cow::Borrowed("column"),
                            table: Cow::Borrowed("another_table"),
                            ..
                        },
                        rhs: ColumnRef {
                            name: Cow::Borrowed("b"),
                            table: Cow::Borrowed("alpha"),
                            ..
                        },
                        ..
                    }),
                    ..
                },
                rhs: TableRef {
                    name: Cow::Borrowed("bravo"),
                    ..
                },
                on: Some(BinaryOp {
                    op: BinaryOpType::Equal,
                    lhs: ColumnRef {
                        name: Cow::Borrowed("a"),
                        ..
                    },
                    rhs: ColumnRef {
                        name: Cow::Borrowed("second"),
                        ..
                    },
                    ..
                }),
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""another_table" JOIN "my_data"."alpha" ON "another_table"."column" < "my_data"."alpha"."b" JOIN "bravo" ON "my_data"."alpha"."a" = "bravo"."second""#
        );
    }

    #[test]
    fn join_right_nested() {
        #[derive(Entity)]
        #[tank(schema = "delta_dataset", name = "delta_table")]
        struct Delta {
            _time_column: time::Date,
            #[tank(name = "the_string")]
            _string_column: Option<String>,
        }

        let join = join!(
            Bravo OUTER JOIN (
                Delta LEFT JOIN Alpha ON Delta::_string_column < Alpha::_b
            ) ON Bravo::_second == Delta::_string_column
        );
        assert!(matches!(
            join,
            Join {
                join: JoinType::Outer,
                lhs: TableRef {
                    name: Cow::Borrowed("bravo"),
                    schema: Cow::Borrowed(""),
                    ..
                },
                rhs: Join {
                    join: JoinType::Left,
                    lhs: TableRef {
                        name: Cow::Borrowed("delta_table"),
                        schema: Cow::Borrowed("delta_dataset"),
                        ..
                    },
                    rhs: TableRef {
                        name: Cow::Borrowed("alpha"),
                        schema: Cow::Borrowed("my_data"),
                        ..
                    },
                    on: Some(BinaryOp {
                        op: BinaryOpType::Less,
                        lhs: ColumnRef {
                            name: Cow::Borrowed("the_string"),
                            table: Cow::Borrowed("delta_table"),
                            schema: Cow::Borrowed("delta_dataset"),
                            ..
                        },
                        rhs: ColumnRef {
                            name: Cow::Borrowed("b"),
                            table: Cow::Borrowed("alpha"),
                            schema: Cow::Borrowed("my_data"),
                            ..
                        },
                        ..
                    }),
                    ..
                },
                on: Some(BinaryOp {
                    op: BinaryOpType::Equal,
                    lhs: ColumnRef {
                        name: Cow::Borrowed("second"),
                        table: Cow::Borrowed("bravo"),
                        ..
                    },
                    rhs: ColumnRef {
                        name: Cow::Borrowed("the_string"),
                        table: Cow::Borrowed("delta_table"),
                        ..
                    },
                    ..
                }),
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""bravo" OUTER JOIN "delta_dataset"."delta_table" LEFT JOIN "my_data"."alpha" ON "delta_dataset"."delta_table"."the_string" < "my_data"."alpha"."b" ON "bravo"."second" = "delta_dataset"."delta_table"."the_string""#
        );
    }

    #[test]
    fn join_chained() {
        #[derive(Entity)]
        struct Some {
            col: Box<i64>,
        }
        let join = join!(Alpha A FULL OUTER JOIN Bravo ON Alpha::_b >= Bravo::_second RIGHT JOIN Some ON Some::col == Bravo::_first);
        assert!(matches!(
            join,
            Join {
                join: JoinType::Right,
                lhs: Join {
                    join: JoinType::Outer,
                    lhs: TableRef {
                        name: Cow::Borrowed("alpha"),
                        schema: Cow::Borrowed("my_data"),
                        alias: Cow::Borrowed("A"),
                        ..
                    },
                    rhs: TableRef {
                        name: Cow::Borrowed("bravo"),
                        // alias: Cow::Borrowed(""),
                        ..
                    },
                    on: Some(BinaryOp {
                        op: BinaryOpType::GreaterEqual,
                        lhs: ColumnRef {
                            name: Cow::Borrowed("b"),
                            table: Cow::Borrowed("alpha"),
                            schema: Cow::Borrowed("my_data"),
                            ..
                        },
                        rhs: ColumnRef {
                            name: Cow::Borrowed("second"),
                            table: Cow::Borrowed("bravo"),
                            ..
                        },
                        ..
                    }),
                    ..
                },
                rhs: TableRef {
                    name: Cow::Borrowed("some"),
                    ..
                },
                on: Some(BinaryOp {
                    op: BinaryOpType::Equal,
                    lhs: ColumnRef {
                        name: Cow::Borrowed("col"),
                        table: Cow::Borrowed("some"),
                        ..
                    },
                    rhs: ColumnRef {
                        name: Cow::Borrowed("first"),
                        table: Cow::Borrowed("bravo"),
                        ..
                    },
                    ..
                }),
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" A OUTER JOIN "bravo" ON "my_data"."alpha"."b" >= "bravo"."second" RIGHT JOIN "some" ON "some"."col" = "bravo"."first""#
        );
    }

    #[test]
    fn join_multi_chained() {
        #[derive(Entity)]
        #[tank(name = "ccc")]
        struct Charlie;

        #[derive(Entity)]
        struct Delta;

        let join = join!(
            Alpha NATURAL JOIN Charlie
                CROSS JOIN Bravo
                    LEFT JOIN Bravo ON Bravo::_second == Alpha::_b
                        CROSS JOIN Delta
        );
        assert!(matches!(
            join,
            Join {
                join: JoinType::Cross,
                lhs: Join {
                    join: JoinType::Left,
                    lhs: Join {
                        join: JoinType::Cross,
                        lhs: Join {
                            join: JoinType::Natural,
                            lhs: TableRef {
                                name: Cow::Borrowed("alpha"),
                                ..
                            },
                            rhs: TableRef {
                                name: Cow::Borrowed("ccc"),
                                ..
                            },
                            on: None,
                            ..
                        },
                        ..
                    },
                    rhs: TableRef {
                        name: Cow::Borrowed("bravo"),
                        ..
                    },
                    on: Some(BinaryOp {
                        op: BinaryOpType::Equal,
                        lhs: ColumnRef {
                            name: Cow::Borrowed("second"),
                            table: Cow::Borrowed("bravo"),
                            ..
                        },
                        rhs: ColumnRef {
                            name: Cow::Borrowed("b"),
                            table: Cow::Borrowed("alpha"),
                            schema: Cow::Borrowed("my_data"),
                            ..
                        },
                        ..
                    }),
                    ..
                },
                rhs: TableRef {
                    name: Cow::Borrowed("delta"),
                    ..
                },
                on: None,
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" NATURAL JOIN "ccc" CROSS JOIN "bravo" LEFT JOIN "bravo" ON "bravo"."second" = "my_data"."alpha"."b" CROSS JOIN "delta""#
        );
    }

    #[test]
    fn join_many_parentheses() {
        let join = join!(
            ((((((Alpha RIGHT JOIN Bravo ON (((((((((((((Alpha::_a)) <= (((((((Bravo::_first))))))))))))))))))))))))
        );
        assert!(matches!(
            join,
            Join {
                join: JoinType::Right,
                lhs: TableRef {
                    name: Cow::Borrowed("alpha"),
                    schema: Cow::Borrowed("my_data"),
                    ..
                },
                rhs: TableRef {
                    name: Cow::Borrowed("bravo"),
                    schema: Cow::Borrowed(""),
                    ..
                },
                on: Some(BinaryOp {
                    op: BinaryOpType::LessEqual,
                    lhs: ColumnRef {
                        name: Cow::Borrowed("a"),
                        table: Cow::Borrowed("alpha"),
                        schema: Cow::Borrowed("my_data"),
                        ..
                    },
                    rhs: ColumnRef {
                        name: Cow::Borrowed("first"),
                        table: Cow::Borrowed("bravo"),
                        schema: Cow::Borrowed(""),
                        ..
                    },
                    ..
                }),
                ..
            }
        ));
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""my_data"."alpha" RIGHT JOIN "bravo" ON "my_data"."alpha"."a" <= "bravo"."first""#
        );
    }

    #[test]
    fn join_with_aliases() {
        #[derive(Entity)]
        #[tank(schema = "common")]
        struct LeftAlias {
            _id: i32,
        }

        #[derive(Entity)]
        #[tank(schema = "common")]
        struct RightAlias {
            _id: i32,
        }

        let join = join!(LeftAlias L JOIN RightAlias R ON L.id == R.id);
        let table_ref = join.table_ref();
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);

        assert_eq!(table_ref.name.as_ref(), "");
        assert_eq!(table_ref.schema.as_ref(), "common");
        assert_eq!(table_ref.alias.as_ref(), "");
        assert_eq!(
            query.as_str(),
            r#""common"."left_alias" L JOIN "common"."right_alias" R ON L.id = R.id"#
        );
    }

    #[test]
    fn join_types() {
        let cases = [
            ("JOIN", JoinType::Default, ":: tank :: JoinType :: Default"),
            (
                "INNER JOIN",
                JoinType::Inner,
                ":: tank :: JoinType :: Inner",
            ),
            (
                "OUTER JOIN",
                JoinType::Outer,
                ":: tank :: JoinType :: Outer",
            ),
            (
                "LEFT OUTER JOIN",
                JoinType::Left,
                ":: tank :: JoinType :: Left",
            ),
            (
                "RIGHT JOIN",
                JoinType::Right,
                ":: tank :: JoinType :: Right",
            ),
            (
                "CROSS JOIN",
                JoinType::Cross,
                ":: tank :: JoinType :: Cross",
            ),
            (
                "NATURAL JOIN",
                JoinType::Natural,
                ":: tank :: JoinType :: Natural",
            ),
        ];

        for (input, expected, tokenized) in cases {
            let join_type = parse_str::<JoinType>(input).expect("Join type should parse");
            assert!(
                matches!(join_type, value if std::mem::discriminant(&value) == std::mem::discriminant(&expected))
            );
            assert_eq!(join_type.to_token_stream().to_string(), tokenized);
        }
    }

    #[test]
    fn join_invalid_syntax() {
        let error = parse_str::<JoinType>("SIDE JOIN").expect_err("Invalid join should fail");
        assert!(error.to_string().contains("Not a join keyword"));
    }

    #[test]
    fn join_table_refs() {
        let orders = TableRef::from(("sales", "orders"));
        let items = "order_items";
        let join = join!(
            #orders o
                JOIN #items i ON o.id == i.order_id
                LEFT JOIN pg_catalog.pg_class c ON i.rel == c.oid
        );
        let mut query = AnyQuery::default();
        join.write_table_name(&WRITER, &mut Default::default(), &mut query);
        assert_eq!(
            query.as_str(),
            r#""sales"."orders" o JOIN "order_items" i ON o.id = i.order_id LEFT JOIN "pg_catalog"."pg_class" c ON i.rel = c.oid"#
        );
    }
}
