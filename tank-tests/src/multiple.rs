#![allow(dead_code)]
use crate::silent_logs;
use futures::stream::{StreamExt, TryStreamExt};
use std::sync::LazyLock;
use tank::{
    AnyQuery, AsQuery, AsValue, Driver, Entity, Executor, QueryResult, Result, Row, Sql, expr,
};
use tokio::sync::Mutex;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Entity, PartialEq, Debug)]
struct One {
    a1: u32,
    string: String,
    c1: u64,
}

#[derive(Entity, PartialEq, Debug)]
struct Two {
    a2: u32,
    string: String,
}

#[derive(Entity, PartialEq, Debug)]
struct Three {
    string: String,
}

pub async fn multiple(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    let driver = executor.driver();
    let mut query = AnyQuery::default();
    query.push_str("    \n\n  \n \n\t\t\n   \n    ");
    silent_logs! {
        // 1
        Sql()
            .drop_table(One::table())
            .if_exists()
            .write_into(&driver.sql_writer(), &mut query);
        // 2
        Sql()
            .drop_table(Two::table())
            .if_exists()
            .write_into(&driver.sql_writer(), &mut query);
        // 3
        Sql()
            .drop_table(Three::table())
            .if_exists()
            .write_into(&driver.sql_writer(), &mut query);
    }
    query.push_str("\t\t");
    // 4
    Sql()
        .create_table(One::table())
        .if_not_exists()
        .write_into(&driver.sql_writer(), &mut query);
    query.push('\n');
    // 5
    Sql()
        .create_table(Two::table())
        .if_not_exists()
        .write_into(&driver.sql_writer(), &mut query);
    // 6
    Sql()
        .create_table(Three::table())
        .if_not_exists()
        .write_into(&driver.sql_writer(), &mut query);
    query.push_str(" ");
    // 7
    Sql()
        .insert_into(Two::table())
        .values(&[
            Two {
                a2: 21,
                string: "aaa".into(),
            },
            Two {
                a2: 22,
                string: "bbb".into(),
            },
            Two {
                a2: 23,
                string: "eee".into(),
            },
        ])
        .write_into(&driver.sql_writer(), &mut query);
    query.push_str("\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n\n");
    // 8
    Sql()
        .insert_into(Three::table())
        .values(&[
            Three {
                string: "ddd".into(),
            },
            Three {
                string: "ccc".into(),
            },
        ])
        .write_into(&driver.sql_writer(), &mut query);
    // 9
    Sql()
        .select([Three::string])
        .from(Three::table())
        .where_expr(true)
        .write_into(&driver.sql_writer(), &mut query);
    // 10
    Sql()
        .insert_into(One::table())
        .values(&[One {
            a1: 11,
            string: "zzz".into(),
            c1: 512,
        }])
        .write_into(&driver.sql_writer(), &mut query);
    // 11
    Sql()
        .select([One::a1, One::string, One::c1])
        .from(One::table())
        .where_expr(true)
        .write_into(&driver.sql_writer(), &mut query);
    // 12
    Sql()
        .select([Two::a2, Two::string])
        .from(Two::table())
        .where_expr(true)
        .write_into(&driver.sql_writer(), &mut query);
    // 13: An empty SELECT still contributes a statement result.
    Sql()
        .select([Two::a2, Two::string])
        .from(Two::table())
        .where_expr(false)
        .write_into(&driver.sql_writer(), &mut query);
    // 14: A write that affects no rows must not disappear either.
    Sql()
        .delete_from(Two::table())
        .where_expr(expr!(Two::a2 == 0))
        .write_into(&driver.sql_writer(), &mut query);
    query.push_str("            \t    \t\t  \n \n \n \t    \n\n\n ");
    let mut query = query.as_query(&driver);
    let result = executor
        .run(&mut query)
        .map_ok(|result| match result {
            QueryResult::Row(row) => QueryResult::Row(row.into_owned()),
            QueryResult::Affected(affected) => QueryResult::Affected(affected),
        })
        .try_collect::<Vec<_>>()
        .await?;
    // 14 statements: 8 writes + 2 rows + 1 write + 1 row + 3 rows + 0 rows + 1 write = 16 items
    assert_eq!(result.len(), 16);
    for (index, result) in result.iter().enumerate() {
        assert_eq!(
            matches!(result, QueryResult::Row(_)),
            [8, 9, 11, 12, 13, 14].contains(&index),
            "Unexpected result kind at index {}",
            index,
        );
    }
    let result = result
        .into_iter()
        .enumerate()
        .filter_map(|(index, result)| match result {
            QueryResult::Row(row) => Some(row),
            QueryResult::Affected(affected) => {
                if index == 15 {
                    if let Some(count) = affected.rows_affected {
                        assert_eq!(count, 0);
                    }
                }
                None
            }
        })
        .collect::<Vec<_>>();
    let expected = result
        .iter()
        .map(|row| String::decode_value(row.get_column("string").unwrap().clone()))
        .collect::<Result<Vec<_>>>()?;
    let projected = executor
        .fetch(&mut query)
        .map(|row| String::decode_value(row?.get_column("string").unwrap().clone()))
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        projected, expected,
        "Fetch flattens all statement rowsets in order"
    );
    let mut result = result;
    result.sort_by(|a, b| {
        let a = a
            .get_column("string")
            .map(|v| String::decode_value(v.clone()))
            .expect("Does not have column \"string\"")
            .expect("The column called `string` is not a VARCHAR");
        let b = b
            .get_column("string")
            .map(|v| String::decode_value(v.clone()))
            .expect("Does not have column \"string\"")
            .expect("The column called `string` is not a VARCHAR");
        Ord::cmp(&a, &b)
    });
    assert_eq!(result.len(), 6);
    let mut result = result.into_iter().peekable();
    assert_eq!(result.peek().unwrap().labels(), ["a2", "string"]);
    assert_eq!(
        Two::from_row(result.peek().unwrap())?,
        Two {
            a2: 21,
            string: "aaa".into()
        }
    );
    result.next();
    assert_eq!(result.peek().unwrap().labels(), ["a2", "string"]);
    assert_eq!(
        Two::from_row(result.peek().unwrap())?,
        Two {
            a2: 22,
            string: "bbb".into()
        }
    );
    result.next();
    assert_eq!(result.peek().unwrap().labels(), ["string"]);
    assert_eq!(
        Three::from_row(result.peek().unwrap())?,
        Three {
            string: "ccc".into(),
        }
    );
    result.next();
    assert_eq!(result.peek().unwrap().labels(), ["string"]);
    assert_eq!(
        Three::from_row(result.peek().unwrap())?,
        Three {
            string: "ddd".into(),
        }
    );
    result.next();
    assert_eq!(result.peek().unwrap().labels(), ["a2", "string"]);
    assert_eq!(
        Two::from_row(result.peek().unwrap())?,
        Two {
            a2: 23,
            string: "eee".into()
        }
    );
    result.next();
    assert_eq!(result.peek().unwrap().labels(), ["a1", "string", "c1"]);
    assert_eq!(
        One::from_row(result.peek().unwrap())?,
        One {
            a1: 11,
            string: "zzz".into(),
            c1: 512,
        }
    );
    result.next();
    assert!(result.next().is_none());
    drop(result);
    let affected = executor.execute(&mut query).await?;
    if let Some(count) = affected.rows_affected {
        assert_eq!(count, 6, "Execute counts writes, not the six selected rows");
    }
    Ok(())
}
