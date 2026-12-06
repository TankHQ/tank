#![allow(dead_code)]
use indoc::indoc;
use tank::{
    ConnectionPool, Driver, Entity, Executor, Sql, cols, expr, join,
    stream::{StreamExt, TryStreamExt},
};

#[derive(Entity)]
#[tank(schema = "comment_schema", name = "commented_entity")]
struct CommentedEntity {
    #[tank(primary_key)]
    id: i32,
    /// Simple single-line comment
    title: String,
    /// Multi-line comment
    /// It's got a quote and a second line
    ///
    /// And a third after an empty line
    notes: Option<String>,
    uncommented: i64,
}

#[derive(Entity, Debug, PartialEq)]
struct PgColumn {
    table_schema: String,
    table_name: String,
    column_name: String,
    ordinal_position: i32,
    comment: String,
}

pub(crate) async fn comments<D: Driver>(pool: &mut impl ConnectionPool<D>) {
    let mut connection = pool
        .get()
        .await
        .expect("Could not get a connection from the pool");
    CommentedEntity::drop_table(&mut connection, true, false)
        .await
        .expect("Failed to drop CommentedEntity table");
    CommentedEntity::create_table(&mut connection, true, true)
        .await
        .expect("Failed to create CommentedEntity table");

    let query = Sql()
        .select(cols!(
            n.nspname as table_schema,
            c.relname as table_name,
            a.attname as column_name,
            a.attnum as ordinal_position,
            d.description as comment
        ))
        .from(join!(
            pg_catalog.pg_description d
                JOIN pg_catalog.pg_class c ON d.objoid == c.oid
                JOIN pg_catalog.pg_namespace n ON c.relnamespace == n.oid
                JOIN pg_catalog.pg_attribute a ON a.attrelid == c.oid && a.attnum == d.objsubid
        ))
        .where_expr(expr!(
            n.nspname == "comment_schema" && c.relname == "commented_entity"
        ))
        .order_by(cols!(a.attnum ASC))
        .build(&connection.driver());
    let rows = connection
        .fetch(query)
        .map(|r| r.and_then(PgColumn::from_row))
        .try_collect::<Vec<_>>()
        .await
        .expect("Failed to query Postgres column comments");
    assert_eq!(
        rows,
        [
            PgColumn {
                table_schema: "comment_schema".into(),
                table_name: "commented_entity".into(),
                column_name: "title".into(),
                ordinal_position: 2,
                comment: "Simple single-line comment".into(),
            },
            PgColumn {
                table_schema: "comment_schema".into(),
                table_name: "commented_entity".into(),
                column_name: "notes".into(),
                ordinal_position: 3,
                comment: indoc! {r#"
                    Multi-line comment
                    It's got a quote and a second line

                    And a third after an empty line
                "#}
                .trim()
                .into(),
            },
        ]
    );
}
