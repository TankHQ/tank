#[cfg(test)]
mod fixtures;

#[cfg(test)]
mod tests {
    use crate::fixtures::{DRIVER, GenericDriver};
    use indoc::indoc;
    use std::{cell::Cell, fmt::Write, iter, sync::LazyLock};
    use tank::{
        Action, AnyQuery, AsQuery, AsValue, BinaryOp, BinaryOpType, BoxQueryBuilder, ColumnDef,
        ColumnRef, Context, DefaultValueType, Driver, Entity, Expression, Fragment,
        InsertIntoQuery, Operand, Order, Ordered, QueryResult, QueryResultOwned, RawQuery,
        RowOwned, RowsAffected, Sql, cols, expr,
    };

    const WRITER: tank::GenericSqlWriter = tank::GenericSqlWriter;

    #[test]
    fn expression_insert_upsert() {
        #[derive(Entity)]
        struct Item {
            #[tank(primary_key)]
            id: i32,
            label: String,
        }

        let row = cols!(? + 1, COALESCE(?, "unknown"));
        let query = Sql()
            .insert_into(Item::table())
            .columns(["id", "label"])
            .values([row])
            .update();
        let expected = indoc! {r#"
            INSERT INTO "item" ("id", "label") VALUES
            (? + 1, COALESCE(?,'unknown'))
            ON CONFLICT ("id") DO UPDATE SET
            "label" = EXCLUDED."label";
        "#}
        .trim();
        assert_eq!(query.build(&DRIVER).as_str(), expected);
        let mut out = AnyQuery::default();
        query.write_into(&DRIVER.sql_writer(), &mut out);
        assert_eq!(out.as_str(), expected);

        // Iterator closures are not evaluated or collected by the builder.
        let visited = Cell::new(0);
        let row = cols!(?, ?);
        let rows = (0..2).map(|_| {
            visited.set(visited.get() + 1);
            row
        });
        let query = Sql()
            .insert_into(Item::table())
            .columns(["id", "label"])
            .values(rows);
        assert_eq!(visited.get(), 0);
        assert_eq!(
            query.build(&DRIVER).as_str(),
            "INSERT INTO \"item\" (\"id\", \"label\") VALUES\n(?, ?),\n(?, ?);"
        );
        assert_eq!(visited.get(), 2);
        assert_eq!(
            query.build(&DRIVER).as_str(),
            "INSERT INTO \"item\" (\"id\", \"label\") VALUES\n(?, ?),\n(?, ?);"
        );
        assert_eq!(visited.get(), 4);

        // A runtime-width parameter row is a lazy iterator, no placeholder Vec.
        let sql = Sql()
            .insert_into(Item::table())
            .columns(["id", "label"])
            .values([iter::repeat_n(&Operand::QuestionMark, 2)])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            "INSERT INTO \"item\" (\"id\", \"label\") VALUES\n(?, ?);"
        );

        let mut out = AnyQuery::new("existing".into());
        Sql()
            .insert_into("item")
            .columns(["id"])
            .values(iter::empty::<[Operand<'_>; 1]>())
            .update()
            .write_into(&DRIVER.sql_writer(), &mut out);
        assert_eq!(out.as_str(), "existing");
    }

    #[test]
    fn query_1() {
        #[derive(Entity)]
        struct MyTable {
            a: u32,
            b: i8,
            c: String,
        }
        let sql = Sql()
            .select(MyTable::columns())
            .from(MyTable::table())
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "a", "b", "c"
                FROM "my_table";
            "#}
            .trim()
        );
    }

    #[test]
    fn query_case() {
        #[derive(Entity)]
        struct Order {
            status: i32,
            amount: f64,
            note: Option<String>,
        }
        let render = |expression: &dyn Expression| {
            let mut sql = AnyQuery::default();
            expression.write_query(
                &WRITER,
                &mut Context::new(Fragment::SqlSelect, false),
                &mut sql,
            );
            sql.as_str().into_owned()
        };
        assert_eq!(
            render(&expr!(if Order::amount > 100.0 {
                "large"
            } else if Order::note == NULL {
                "unknown"
            } else {
                "small"
            })),
            r#"CASE WHEN "amount" > 100.0 THEN 'large' WHEN "note" IS NULL THEN 'unknown' ELSE 'small' END"#,
        );
        assert_eq!(
            render(&expr!(if Order::status == 1 {
                "open"
            })),
            r#"CASE WHEN "status" = 1 THEN 'open' END"#,
        );
        let closed = 3;
        assert_eq!(
            render(&expr!(match Order::status {
                1 => "open",
                2 | #closed => "closed",
                -1 => "invalid",
                _ => "unknown",
            })),
            r#"CASE "status" WHEN 1 THEN 'open' WHEN 2 THEN 'closed' WHEN 3 THEN 'closed' WHEN -1 THEN 'invalid' ELSE 'unknown' END"#,
        );
        assert_eq!(
            render(&expr!(
                CAST(if Order::status == 0 {
                    "invalid"
                } else {
                    CAST(Order::status as String)
                } as i64)
                    + 1
            )),
            r#"CAST(CASE WHEN "status" = 0 THEN 'invalid' ELSE CAST("status" AS TEXT) END AS BIGINT) + 1"#,
        );
    }

    #[test]
    fn query_2() {
        #[derive(Entity)]
        #[tank(name = "the table")]
        struct TheTable {
            #[tank(name = "the_column")]
            some_col: i128,
            second_column: Box<String>,
        }
        let sql = Sql()
            .select([TheTable::second_column, TheTable::some_col])
            .from(TheTable::table())
            .where_expr(expr!(
                TheTable::second_column == "So%" as LIKE
                    || TheTable::some_col >= 0 && TheTable::some_col < 10
            ))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "second_column", "the_column"
                FROM "the table"
                WHERE "second_column" LIKE 'So%' OR "the_column" >= 0 AND "the_column" < 10;
            "#}
            .trim()
        );
    }

    #[test]
    fn query_3() {
        #[derive(Entity)]
        struct Orders {
            customer_id: u32,
            amount: f64,
            status: String,
        }
        let sql = Sql()
            .select(cols!(Orders::customer_id, SUM(Orders::amount)))
            .from(Orders::table())
            .where_expr(expr!(Orders::status == "completed"))
            .group_by([Orders::customer_id])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "customer_id", SUM("amount")
                FROM "orders"
                WHERE "status" = 'completed'
                GROUP BY "customer_id";
            "#}
            .trim()
        );

        let sql = Sql()
            .select(cols!(Orders::customer_id as cid, SUM(Orders::amount)))
            .from(Orders::table())
            .group_by(cols!(Orders::customer_id as cid))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "customer_id" AS "cid", SUM("amount")
                FROM "orders"
                GROUP BY "customer_id";
            "#}
            .trim()
        );
    }

    #[test]
    fn query_4() {
        #[derive(Entity)]
        struct Sales {
            region: String,
            product: String,
            revenue: f64,
        }
        let sql = Sql()
            .select(cols!(Sales::region, SUM(Sales::revenue)))
            .from(Sales::table())
            .where_expr(expr!(Sales::revenue > 0))
            .group_by([Sales::region])
            .having(expr!(SUM(Sales::revenue) > 1000))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "region", SUM("revenue")
                FROM "sales"
                WHERE "revenue" > 0
                GROUP BY "region"
                HAVING SUM("revenue") > 1000;
            "#}
            .trim()
        );
    }

    #[test]
    fn query_5() {
        #[derive(Entity)]
        struct Products {
            name: String,
            price: f64,
            category: String,
        }
        let sql = Sql()
            .select(Products::columns())
            .from(Products::table())
            .where_expr(expr!(Products::category == "electronics"))
            .order_by(cols!(Products::price ASC))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "name", "price", "category"
                FROM "products"
                WHERE "category" = 'electronics'
                ORDER BY "price" ASC;
            "#}
            .trim()
        );
    }

    #[test]
    fn query_6() {
        #[derive(Entity)]
        struct Events {
            id: u64,
            timestamp: i64,
            level: String,
        }
        let sql = Sql()
            .select(Events::columns())
            .from(Events::table())
            .order_by(cols!(Events::timestamp DESC))
            .limit(Some(50))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "id", "timestamp", "level"
                FROM "events"
                ORDER BY "timestamp" DESC
                LIMIT 50;
            "#}
            .trim()
        );
    }

    #[test]
    fn query_7() {
        #[derive(Entity)]
        struct Employees {
            department: String,
            name: String,
            salary: f64,
        }
        let sql = Sql()
            .select(Employees::columns())
            .from(Employees::table())
            .order_by(cols!(Employees::department ASC, Employees::salary DESC))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "department", "name", "salary"
                FROM "employees"
                ORDER BY "department" ASC, "salary" DESC;
            "#}
            .trim()
        );
    }

    #[test]
    fn query_8() {
        #[derive(Entity)]
        struct Transactions {
            account_id: u32,
            category: String,
            amount: f64,
            created_at: i64,
        }
        let sql = Sql()
            .select(cols!(
                Transactions::account_id,
                Transactions::category,
                SUM(Transactions::amount),
                COUNT(*)
            ))
            .from(Transactions::table())
            .where_expr(expr!(Transactions::created_at > 1700000000))
            .group_by(cols!(Transactions::account_id, Transactions::category))
            .having(expr!(COUNT(*) > 5))
            .order_by(cols!(SUM(Transactions::amount) DESC))
            .limit(Some(100))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "account_id", "category", SUM("amount"), COUNT(*)
                FROM "transactions"
                WHERE "created_at" > 1700000000
                GROUP BY "account_id", "category"
                HAVING COUNT(*) > 5
                ORDER BY SUM("amount") DESC
                LIMIT 100;
            "#}
            .trim()
        );
    }

    #[test]
    fn query_9() {
        #[derive(Entity)]
        struct Metrics {
            region: String,
            service: String,
            latency_ms: f64,
        }
        let sql = Sql()
            .select(cols!(
                Metrics::region,
                Metrics::service,
                AVG(Metrics::latency_ms)
            ))
            .from(Metrics::table())
            .group_by([Metrics::region, Metrics::service])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "region", "service", AVG("latency_ms")
                FROM "metrics"
                GROUP BY "region", "service";
            "#}
            .trim()
        );
    }

    #[test]
    fn query_create_table() {
        #[derive(Entity)]
        struct Widget {
            id: u32,
            name: String,
        }
        let sql = Sql().create_table(Widget::table()).build(&DRIVER);
        let result = sql.as_str();
        assert!(result.contains("CREATE TABLE"));
        assert!(result.contains("\"widget\""));
        let sql = Sql()
            .create_table(Widget::table())
            .if_not_exists()
            .build(&DRIVER);
        assert!(sql.as_str().contains("IF NOT EXISTS"));

        // Entity columns name the constraints.
        let sql = Sql()
            .create_table("widget_copy")
            .columns(Widget::columns().iter().cloned())
            .primary_key([Widget::id])
            .unique([Widget::name])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                CREATE TABLE "widget_copy" (
                "id" UINTEGER PRIMARY KEY,
                "name" TEXT NOT NULL,
                UNIQUE ("name"));
            "#}
            .trim()
        );

        // Runtime columns, without an entity.
        let builder = Sql().create_table("runtime").if_not_exists().columns([
            ColumnDef::from_type::<i32>("id").primary_key(),
            ColumnDef::from_type::<String>("name").nullable(true),
        ]);
        assert_eq!(builder.get_table().columns.len(), 2);
        assert_eq!(builder.get_table().columns[0].name(), "id");
        assert_eq!(builder.get_table().columns[1].name(), "name");
        assert_eq!(
            builder.build(&DRIVER).as_str(),
            indoc! {r#"
                CREATE TABLE IF NOT EXISTS "runtime" (
                "id" INTEGER PRIMARY KEY,
                "name" TEXT);
            "#}
            .trim()
        );

        // Composite keys, grouped unique constraints, foreign keys and defaults.
        let sql = Sql()
            .create_table("child")
            .columns([
                ColumnDef::from_type::<i32>("a"),
                ColumnDef::from_type::<i32>("b"),
                ColumnDef::from_type::<String>("c").nullable(true),
                ColumnDef::from_type::<i32>("parent_id")
                    .references(ColumnRef {
                        name: "id".into(),
                        table: "parent".into(),
                        schema: "lookup".into(),
                    })
                    .on_delete(Action::Cascade)
                    .default_value(0_i64),
            ])
            .primary_key(["a", "b"])
            .unique(["a", "c"])
            .unique(["b"])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                CREATE TABLE "child" (
                "a" INTEGER,
                "b" INTEGER,
                "c" TEXT,
                "parent_id" INTEGER NOT NULL DEFAULT 0,
                PRIMARY KEY ("a", "b"),
                UNIQUE ("a", "c"),
                UNIQUE ("b"),
                FOREIGN KEY ("parent_id") REFERENCES "lookup"."parent"("id") ON DELETE CASCADE);
            "#}
            .trim()
        );

        // A single column key named by the table replaces the one of the columns.
        let builder = Sql()
            .create_table("keyed")
            .columns([
                ColumnDef::from_type::<i32>("id"),
                ColumnDef::from_type::<i32>("other").primary_key(),
            ])
            .primary_key(["id"]);
        let primary_key = builder.get_table().primary_key().map(ColumnDef::name);
        assert!(primary_key.eq(["id"]));
        assert_eq!(
            builder.build(&DRIVER).as_str(),
            indoc! {r#"
                CREATE TABLE "keyed" (
                "id" INTEGER PRIMARY KEY,
                "other" INTEGER NOT NULL);
            "#}
            .trim()
        );

        // The key order is its own, not the columns one.
        let builder = Sql()
            .create_table("pair")
            .columns([
                ColumnDef::from_type::<i32>("a"),
                ColumnDef::from_type::<i32>("b"),
            ])
            .primary_key(["b", "a"]);
        let primary_key = builder.get_table().primary_key().map(ColumnDef::name);
        assert!(primary_key.eq(["b", "a"]));
        assert_eq!(
            builder.build(&DRIVER).as_str(),
            indoc! {r#"
                CREATE TABLE "pair" (
                "a" INTEGER,
                "b" INTEGER,
                PRIMARY KEY ("b", "a"));
            "#}
            .trim()
        );

        // Several marked columns form a composite key, in declaration order.
        let builder = Sql().create_table("marked").columns([
            ColumnDef::from_type::<i32>("a").primary_key(),
            ColumnDef::from_type::<i32>("b").primary_key(),
        ]);
        let primary_key = builder.get_table().primary_key().map(ColumnDef::name);
        assert!(primary_key.eq(["a", "b"]));
        assert_eq!(
            builder.build(&DRIVER).as_str(),
            indoc! {r#"
                CREATE TABLE "marked" (
                "a" INTEGER,
                "b" INTEGER,
                PRIMARY KEY ("a", "b"));
            "#}
            .trim()
        );
    }

    #[test]
    fn query_drop_table() {
        #[derive(Entity)]
        struct Widget {
            id: u32,
        }
        let sql = Sql().drop_table(Widget::table()).build(&DRIVER);
        assert!(sql.as_str().contains("DROP TABLE"));
        let sql = Sql().drop_table(Widget::table()).if_exists().build(&DRIVER);
        assert!(sql.as_str().contains("IF EXISTS"));
    }

    #[test]
    fn query_update() {
        #[derive(Entity)]
        struct Item {
            id: u32,
            price: f64,
            note: String,
        }
        let sql = Sql()
            .update(Item::table())
            .set(cols!(Item::price == Item::price * 1.001))
            .where_expr(expr!(Item::id == 7))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                UPDATE "item"
                SET "price" = "price" * 1.001
                WHERE "id" = 7;
            "#}
            .trim()
        );
        let sql = Sql()
            .update(Item::table())
            .set(cols!(Item::price == 0.0, Item::note == "none"))
            .where_expr(true)
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                UPDATE "item"
                SET "price" = 0.0,
                "note" = 'none';
            "#}
            .trim()
        );
        let sql = Sql()
            .update(Item::table())
            .set(cols!(Item::note == "none"))
            .where_expr(true)
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                UPDATE "item"
                SET "note" = 'none';
            "#}
            .trim()
        );
    }

    #[test]
    fn boxed_query_builders() {
        #[derive(Entity)]
        struct Item {
            #[tank(primary_key)]
            id: i32,
            label: String,
        }
        static ITEM: LazyLock<Item> = LazyLock::new(|| Item {
            id: 1,
            label: "a".into(),
        });
        let item = &*ITEM;
        // Built without a driver, rendered later by whichever driver executes it.
        let queries: Vec<BoxQueryBuilder> = vec![
            Sql().create_table(Item::table()).boxed(),
            Sql().insert_into(Item::table()).values([item]).boxed(),
            Sql()
                .select(Item::columns())
                .from(Item::table())
                .where_expr(true)
                .boxed(),
            Sql()
                .delete_from(Item::table())
                .where_expr(expr!(Item::id == 1))
                .boxed(),
        ];
        let direct = [
            Sql().create_table(Item::table()).build(&DRIVER),
            Sql()
                .insert_into(Item::table())
                .values([item])
                .build(&DRIVER),
            Sql()
                .select(Item::columns())
                .from(Item::table())
                .where_expr(true)
                .build(&DRIVER),
            Sql()
                .delete_from(Item::table())
                .where_expr(expr!(Item::id == 1))
                .build(&DRIVER),
        ];
        for (query, direct) in queries.iter().zip(direct) {
            let mut rendered = AsQuery::<GenericDriver>::as_query(query, &DRIVER);
            assert_eq!(rendered.as_mut().as_str(), direct.as_str());
        }
    }

    #[test]
    fn query_insert() {
        #[derive(Entity)]
        struct Item {
            id: u32,
            label: String,
        }
        let items = vec![
            Item {
                id: 1,
                label: "a".into(),
            },
            Item {
                id: 2,
                label: "b".into(),
            },
        ];
        let sql = Sql()
            .insert_into(Item::table())
            .values(items.iter())
            .build(&DRIVER);
        let result = sql.as_str();
        assert!(result.contains("INSERT INTO"));
        assert!(result.contains("\"item\""));
        let sql = Sql()
            .insert_into(Item::table())
            .values(&items)
            .update()
            .build(&DRIVER);
        assert!(sql.as_str().contains("INSERT INTO"));
    }

    #[test]
    fn query_insert_forms() {
        #[derive(Entity, Clone)]
        struct Item {
            #[tank(primary_key)]
            id: u32,
            label: String,
        }
        let items = [Item {
            id: 1,
            label: "a".into(),
        }];

        let mut archive = Item::table().clone();
        archive.name = "archive".into();
        let sql = Sql()
            .insert_into(archive)
            .values(&items)
            .update()
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "archive" ("id", "label") VALUES
                (1, 'a')
                ON CONFLICT ("id") DO UPDATE SET
                "label" = EXCLUDED."label";
            "#}
            .trim()
        );

        // Rows of values, the upsert uses the primary key of the target table
        let rows = [[2_u32.as_value(), "b".as_value()]];
        let sql = Sql()
            .insert_into(Item::table())
            .columns(["id", "label"])
            .values(&rows)
            .update()
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "item" ("id", "label") VALUES
                (2, 'b')
                ON CONFLICT ("id") DO UPDATE SET
                "label" = EXCLUDED."label";
            "#}
            .trim()
        );
        // Without a primary key there is nothing to upsert on
        let sql = Sql()
            .insert_into("logs")
            .columns(["id", "label"])
            .values(&rows)
            .update()
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "logs" ("id", "label") VALUES
                (2, 'b');
            "#}
            .trim()
        );

        // Rows of expressions, such as the parameters bound by a prepared statement
        let sql = Sql()
            .insert_into(Item::table())
            .columns(["id", "label"])
            .values([cols!(?, ?)])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "item" ("id", "label") VALUES
                (?, ?);
            "#}
            .trim()
        );
        let placeholders = [cols!(?, ?), cols!(?, ?)];
        let sql = Sql()
            .insert_into(Item::table())
            .columns(["id", "label"])
            .values(placeholders)
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "item" ("id", "label") VALUES
                (?, ?),
                (?, ?);
            "#}
            .trim()
        );

        // Rows of a query
        let sql = Sql()
            .insert_into("archive")
            .select(Item::columns())
            .from(Item::table())
            .where_expr(expr!(Item::id > 10))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "archive"
                SELECT "id", "label"
                FROM "item"
                WHERE "id" > 10;
            "#}
            .trim()
        );

        // Rows of a query into named columns
        let sql = Sql()
            .insert_into(("backup", "archive"))
            .columns(["id", "label"])
            .select(Item::columns())
            .from(Item::table())
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "backup"."archive" ("id", "label")
                SELECT "id", "label"
                FROM "item";
            "#}
            .trim()
        );
    }

    #[test]
    fn query_limit() {
        #[derive(Entity)]
        struct Limitable {
            x: u32,
        }
        let sql = Sql()
            .select(Limitable::columns())
            .from(Limitable::table())
            .order_by(cols!(Limitable::x ASC))
            .limit(Some(10))
            .build(&DRIVER);
        assert!(sql.as_str().contains("LIMIT 10"));
        let sql = Sql()
            .select(Limitable::columns())
            .from(Limitable::table())
            .order_by(cols!(Limitable::x ASC))
            .limit(None)
            .build(&DRIVER);
        assert!(!sql.as_str().contains("LIMIT"));
    }

    #[test]
    fn query_distinct() {
        #[derive(Entity)]
        struct Distinctable {
            x: u32,
        }
        let query = Sql()
            .select(Distinctable::columns())
            .distinct()
            .from(Distinctable::table())
            .limit(Some(10));
        assert!(query.is_distinct());
        let sql = query.build(&DRIVER);
        assert!(
            sql.as_str().starts_with("SELECT DISTINCT "),
            "{}",
            sql.as_str()
        );
    }

    #[test]
    fn query_offset() {
        #[derive(Entity)]
        struct Offsettable {
            x: u32,
        }
        let order = cols!(Offsettable::x ASC);
        let query = Sql()
            .select(Offsettable::columns())
            .from(Offsettable::table())
            .order_by(order)
            .limit(Some(10))
            .offset(Some(5));
        assert_eq!(query.get_offset(), Some(5));
        let sql = query.build(&DRIVER);
        assert!(sql.as_str().contains("LIMIT 10"), "{}", sql.as_str());
        assert!(sql.as_str().contains("OFFSET 5"), "{}", sql.as_str());
    }

    #[test]
    fn offset_without_limit() {
        #[derive(Entity)]
        struct OffsetOnly {
            x: u32,
        }
        let query = Sql()
            .select(OffsetOnly::columns())
            .from(OffsetOnly::table())
            .offset(Some(5));
        let sql = query.build(&DRIVER);
        assert!(!sql.as_str().contains("LIMIT"), "{}", sql.as_str());
        assert!(sql.as_str().contains("OFFSET 5"), "{}", sql.as_str());
    }

    #[test]
    fn query_18() {
        #[derive(Entity)]
        struct Tbl {
            col_a: u32,
            col_b: String,
        }
        let gb = cols!(Tbl::col_a);
        let ob = cols!(Tbl::col_a ASC);
        let q = Sql()
            .select(Tbl::columns())
            .from(Tbl::table())
            .where_expr(expr!(Tbl::col_a > 0))
            .group_by(gb)
            .having(expr!(Tbl::col_b != NULL))
            .order_by(ob)
            .limit(Some(5));

        // Exercise all getters
        let _sel: Vec<_> = q.get_select().collect();
        assert!(q.get_from().is_some());
        assert!(q.get_where().is_some());
        let _gb: Vec<_> = q.get_group_by().collect();
        assert!(q.get_having().is_some());
        let _ob: Vec<_> = q.get_order_by().collect();
        assert_eq!(q.get_limit(), Some(5));
        assert_eq!(q.get_offset(), None);
        assert!(!q.is_distinct());
    }

    #[test]
    fn query_builder_getters() {
        #[derive(Entity)]
        struct Foo {
            id: u32,
        }
        assert!(!Sql().create_table(Foo::table()).get_not_exists());
        assert!(
            Sql()
                .create_table(Foo::table())
                .if_not_exists()
                .get_not_exists()
        );
        assert!(!Sql().drop_table(Foo::table()).get_exists());
        assert!(Sql().drop_table(Foo::table()).if_exists().get_exists());
        let rows = vec![Foo { id: 1 }];
        assert!(!Sql().insert_into(Foo::table()).values(&rows).get_update());
        assert!(
            Sql()
                .insert_into(Foo::table())
                .values(&rows)
                .update()
                .get_update()
        );
        let assignments = [&expr!(Foo::id == 1) as &dyn Expression];
        let update = Sql().update(Foo::table()).set(assignments.as_slice());
        assert_eq!(update.get_from().name, "foo");
        assert_eq!(update.get_set().count(), 1);
        assert!(update.get_where().is_none());
        let update = update.where_expr(expr!(Foo::id == 2));
        assert!(update.get_where().is_some());
        assert_eq!(update.get_set().count(), 1);
        assert!(Sql().delete_from(Foo::table()).get_where().is_none());
        assert!(
            Sql()
                .delete_from(Foo::table())
                .where_expr(expr!(Foo::id == 1))
                .get_where()
                .is_some()
        );
    }

    #[test]
    fn raw_query_helpers() {
        let rq = RawQuery("SELECT * FROM t".to_string());
        assert_eq!(format!("{rq}"), "SELECT * FROM t");
        let mut rq = RawQuery("SELECT ?".to_string());
        assert_eq!(rq.0, "SELECT ?");
        rq.0.clear();
        assert!(rq.0.is_empty());

        let rq = RawQuery("hello".to_string());
        assert_eq!(rq.0, "hello");

        let mut q = AnyQuery::default();
        let _ = q.write_str("SELECT 1");
        let s: String = q.into();
        assert_eq!(s, "SELECT 1");

        let row = tank::RowOwned::default();
        let QueryResult::Row(_row) = QueryResult::Row(row) else {
            unreachable!()
        };
        assert!(matches!(
            QueryResult::<tank::RowOwned>::from(RowsAffected::default()),
            QueryResult::Affected(_)
        ));
    }

    #[test]
    fn owned_results() {
        let results: Vec<QueryResultOwned> = vec![
            QueryResult::Affected(RowsAffected {
                rows_affected: Some(2),
                last_affected_id: Some(7),
            }),
            QueryResult::Row(RowOwned::default()),
            QueryResult::Row(RowOwned::default()),
        ];
        assert_eq!(results.len(), 3);
        assert!(matches!(&results[0], QueryResult::Affected(_)));
        assert!(matches!(&results[1], QueryResult::Row(_)));
        assert_eq!(
            results
                .into_iter()
                .filter_map(|result| match result {
                    QueryResult::Row(row) => Some(row),
                    QueryResult::Affected(_) => None,
                })
                .count(),
            2,
        );
    }

    #[test]
    fn affected_aggregation() {
        let results = [
            QueryResult::Affected(RowsAffected {
                rows_affected: Some(2),
                last_affected_id: Some(7),
            }),
            QueryResult::Row(0),
            QueryResult::Row(1),
            QueryResult::Affected(RowsAffected::default()),
            QueryResult::Affected(RowsAffected {
                rows_affected: Some(4),
                last_affected_id: Some(9),
            }),
        ];
        let mut affected = RowsAffected::default();
        for result in results {
            if let QueryResult::Affected(result) = result {
                affected.extend([result]);
            }
        }
        assert_eq!(affected.rows_affected, Some(6));
        assert_eq!(affected.last_affected_id, Some(9));
    }

    #[test]
    fn query_schema_ddl() {
        let create = Sql().create_schema("operations");
        assert!(!create.get_not_exists());
        assert_eq!(create.get_table().schema, "operations");
        assert_eq!(
            create.build(&DRIVER).as_str(),
            r#"CREATE SCHEMA "operations";"#
        );

        let create_guard = Sql().create_schema("operations").if_not_exists();
        assert!(create_guard.get_not_exists());
        assert_eq!(
            create_guard.build(&DRIVER).as_str(),
            r#"CREATE SCHEMA IF NOT EXISTS "operations";"#
        );

        let boxed = create_guard.boxed();
        let rendered = AsQuery::<GenericDriver>::as_query(boxed, &DRIVER);
        assert_eq!(
            rendered.as_str(),
            r#"CREATE SCHEMA IF NOT EXISTS "operations";"#
        );

        let drop_s = Sql().drop_schema("operations");
        assert!(!drop_s.get_exists());
        assert_eq!(
            drop_s.build(&DRIVER).as_str(),
            r#"DROP SCHEMA "operations";"#
        );

        let drop_guard = Sql().drop_schema("operations").if_exists();
        assert!(drop_guard.get_exists());
        assert_eq!(
            drop_guard.build(&DRIVER).as_str(),
            r#"DROP SCHEMA IF EXISTS "operations";"#
        );
    }

    #[test]
    fn query_create_constraints() {
        #[derive(Entity)]
        #[tank(schema = "ops", name = "parent")]
        struct Parent {
            #[tank(primary_key)]
            id: i32,
            code: String,
        }

        // Add unique constraint directly on an entity table without re-specifying columns.
        let sql = Sql()
            .create_table(Parent::table())
            .if_not_exists()
            .unique([Parent::code])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                CREATE TABLE IF NOT EXISTS "ops"."parent" (
                "id" INTEGER PRIMARY KEY,
                "code" TEXT NOT NULL,
                UNIQUE ("code"));
            "#}
            .trim()
        );

        // Full ColumnDef builder surface including references shorthands, type_override,
        // clustering_key, default_expr, and comment.
        let dynamic_table = ("ops".to_string(), format!("gear_{}", 2026));
        let builder = Sql().create_table(dynamic_table).if_not_exists().columns([
            ColumnDef::from_type::<i32>("id").primary_key(),
            ColumnDef::from_type::<String>("slot")
                .primary_key()
                .clustering_key(),
            ColumnDef::from_type::<String>("callsign")
                .type_override("", "VARCHAR(32)")
                .unique()
                .default_value(String::from("unassigned"))
                .comment("Assigned radio callsign"),
            ColumnDef::from_type::<i32>("level").default_expr(DefaultValueType::from(1_i64)),
            ColumnDef::from_type::<i32>("parent_id")
                .references(Parent::id)
                .on_delete(Action::Cascade)
                .on_update(Action::Restrict),
            ColumnDef::from_type::<i32>("backup_id").references(("ops", "parent", "id")),
        ]);
        assert_eq!(builder.get_table().columns[0].table(), "gear_2026");
        assert_eq!(builder.get_table().columns[0].schema(), "ops");
        assert!(builder.get_table().columns[1].clustering_key);
        assert_eq!(
            builder.get_table().columns[2].comment,
            "Assigned radio callsign"
        );
        assert_eq!(
            builder.build(&DRIVER).as_str(),
            indoc! {r#"
                CREATE TABLE IF NOT EXISTS "ops"."gear_2026" (
                "id" INTEGER,
                "slot" TEXT,
                "callsign" VARCHAR(32) NOT NULL DEFAULT 'unassigned' UNIQUE,
                "level" INTEGER NOT NULL DEFAULT 1,
                "parent_id" INTEGER NOT NULL,
                "backup_id" INTEGER NOT NULL,
                PRIMARY KEY ("id", "slot"),
                FOREIGN KEY ("parent_id") REFERENCES "ops"."parent"("id") ON DELETE CASCADE ON UPDATE RESTRICT,
                FOREIGN KEY ("backup_id") REFERENCES "ops"."parent"("id"));
            "#}
            .trim()
        );
    }

    #[test]
    fn query_insert_iterators() {
        #[derive(Entity)]
        #[tank(name = "signals")]
        struct Signal {
            #[tank(primary_key)]
            id: i32,
            #[tank(name = "rssi")]
            strength: i32,
        }

        // Mapped iterator producing owned entities works even without `Clone` on the entity.
        let sql = Sql()
            .insert_into(Signal::table())
            .values((1..=3).map(|id| Signal {
                id,
                strength: -40 - id,
            }))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "signals" ("id", "rssi") VALUES
                (1, -41),
                (2, -42),
                (3, -43);
            "#}
            .trim()
        );

        // Filtered slice iterator borrows without cloning.
        let batch = [
            Signal {
                id: 1,
                strength: -40,
            },
            Signal {
                id: 2,
                strength: -90,
            },
            Signal {
                id: 3,
                strength: -55,
            },
        ];
        let sql = Sql()
            .insert_into(Signal::table())
            .values(batch.iter().filter(|s| s.strength > -60))
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "signals" ("id", "rssi") VALUES
                (1, -40),
                (3, -55);
            "#}
            .trim()
        );

        // Typed ColumnRefs in `.columns(...)` honor `#[tank(name = "...")]`.
        let sql = Sql()
            .insert_into(Signal::table())
            .columns([Signal::id, Signal::strength])
            .values([cols!(?, ?)])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                INSERT INTO "signals" ("id", "rssi") VALUES
                (?, ?);
            "#}
            .trim()
        );

        // Owned Clone entities can be boxed without a static binding.
        #[derive(Entity, Clone)]
        #[tank(name = "tags")]
        struct Tag {
            #[tank(primary_key)]
            id: i32,
            name: String,
        }
        let boxed = Sql()
            .insert_into(Tag::table())
            .values([
                Tag {
                    id: 1,
                    name: "alpha".into(),
                },
                Tag {
                    id: 2,
                    name: "bravo".into(),
                },
            ])
            .boxed();
        assert_eq!(
            boxed.build(&DRIVER).as_str(),
            indoc! {r#"
                INSERT INTO "tags" ("id", "name") VALUES
                (1, 'alpha'),
                (2, 'bravo');
            "#}
            .trim()
        );
    }

    #[test]
    fn query_dynamic_expressions() {
        #[derive(Entity)]
        #[tank(name = "units")]
        struct Unit {
            #[tank(primary_key)]
            id: i32,
            sector: String,
            strength: i32,
        }

        // Dynamic WHERE tree using Box<dyn Expression>.
        let mut filter: Box<dyn Expression> = Box::new(expr!(Unit::strength > 0));
        let min_sector = Some("North");
        if let Some(sector) = min_sector {
            filter = Box::new(BinaryOp {
                op: BinaryOpType::And,
                lhs: filter,
                rhs: expr!(Unit::sector == #sector),
            });
        }
        let sql = Sql()
            .select([Unit::id, Unit::sector])
            .from(Unit::table())
            .where_expr(filter)
            .order_by([Ordered {
                expression: Unit::strength,
                order: Order::DESC,
            }])
            .build(&DRIVER);
        assert_eq!(
            sql.as_str(),
            indoc! {r#"
                SELECT "id", "sector"
                FROM "units"
                WHERE "strength" > 0 AND "sector" = 'North'
                ORDER BY "strength" DESC;
            "#}
            .trim()
        );

        // Cloned owned expression in `.set([expr!(...)])` boxes cleanly.
        let boxed = Sql()
            .update(Unit::table())
            .set([expr!(Unit::strength == 100)])
            .where_expr(expr!(Unit::id == 1))
            .boxed();
        assert_eq!(
            boxed.build(&DRIVER).as_str(),
            indoc! {r#"
                UPDATE "units"
                SET "strength" = 100
                WHERE "id" = 1;
            "#}
            .trim()
        );
    }
}
