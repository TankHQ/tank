#![allow(dead_code)]
#![allow(unused_imports)]
use crate::silent_logs;
use futures::stream::TryStreamExt;
use std::{borrow::Cow, pin::pin, sync::LazyLock};
use tank::{
    AnyQuery, Driver, Entity, Executor, Query, QueryResult, RawQuery, Result, Sql, SqlWriter, expr,
};
use tokio::sync::Mutex;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Entity, Debug, PartialEq)]
struct Arrays1 {
    #[cfg(not(feature = "disable-intervals"))]
    aa: [time::Duration; 3],
    bb: Option<[[f32; 4]; 2]>,
    cc: [[[[i8; 1]; 1]; 3]; 1],
    dd: [[[[[i64; 3]; 1]; 1]; 2]; 1],
}

#[derive(Entity, Debug, PartialEq)]
struct Arrays2 {
    alpha: [i32; 5],
    bravo: [[u8; 2]; 3],
    charlie: [[[bool; 2]; 1]; 2],
    delta: [[[[f64; 2]; 2]; 1]; 1],
    echo: [[[Cow<'static, str>; 2]; 2]; 1],
}

pub async fn arrays1(executor: &mut impl Executor) -> Result<()> {
    let _ = MUTEX.lock().await;

    // Setup
    silent_logs! {
        Arrays1::drop_table(executor, true, false).await?;
        Arrays2::drop_table(executor, true, false).await?;
    }
    Arrays1::create_table(executor, false, true).await?;
    Arrays2::create_table(executor, false, true).await?;

    Arrays1::insert_many(
        executor,
        &[
            Arrays1 {
                #[cfg(not(feature = "disable-intervals"))]
                aa: [
                    time::Duration::seconds(1),
                    time::Duration::seconds(2),
                    time::Duration::seconds(3),
                ],
                bb: None,
                cc: [[[[10]], [[20]], [[30]]]],
                dd: [[[[[100, 200, 300]]], [[[400, 500, 600]]]]],
            },
            Arrays1 {
                #[cfg(not(feature = "disable-intervals"))]
                aa: [
                    time::Duration::milliseconds(150),
                    time::Duration::milliseconds(250),
                    time::Duration::milliseconds(350),
                ],
                bb: [[9.9, 8.8, 7.7, 6.6], [5.5, 4.4, 3.3, 2.2]].into(),
                cc: [[[[1]], [[2]], [[3]]]],
                dd: [[[[[7, 8, 9]]], [[[10, 11, 12]]]]],
            },
        ],
    )
    .await?;
    {
        let mut stream = pin!(Arrays1::find_many(executor, true, None));
        while let Some(value) = stream.try_next().await? {
            if value.bb.is_none() {
                assert_eq!(
                    value,
                    Arrays1 {
                        #[cfg(not(feature = "disable-intervals"))]
                        aa: [
                            time::Duration::seconds(1),
                            time::Duration::seconds(2),
                            time::Duration::seconds(3),
                        ],
                        bb: None,
                        cc: [[[[10]], [[20]], [[30]]]],
                        dd: [[[[[100, 200, 300]]], [[[400, 500, 600]]]]],
                    }
                );
            } else {
                assert_eq!(
                    value,
                    Arrays1 {
                        #[cfg(not(feature = "disable-intervals"))]
                        aa: [
                            time::Duration::milliseconds(150),
                            time::Duration::milliseconds(250),
                            time::Duration::milliseconds(350),
                        ],
                        bb: [[9.9, 8.8, 7.7, 6.6], [5.5, 4.4, 3.3, 2.2]].into(),
                        cc: [[[[1]], [[2]], [[3]]]],
                        dd: [[[[[7, 8, 9]]], [[[10, 11, 12]]]]],
                    }
                );
            }
        }
    }

    // Multiple statements
    #[cfg(not(feature = "disable-multiple-statements"))]
    {
        let mut query = AnyQuery::default();
        let driver = executor.driver();
        let writer = driver.sql_writer();
        silent_logs! {
            writer.write_drop_table(&mut query, Sql().drop_table(Arrays1::table()).if_exists());
            writer.write_drop_table(&mut query, Sql().drop_table(Arrays2::table()).if_exists());
        }
        writer.write_create_table(
            &mut query,
            Sql().create_table(Arrays1::table()).if_not_exists(),
        );
        writer.write_create_table(
            &mut query,
            Sql().create_table(Arrays2::table()).if_not_exists(),
        );
        let value = Arrays1 {
            #[cfg(not(feature = "disable-intervals"))]
            aa: [
                time::Duration::seconds(1),
                time::Duration::seconds(2),
                time::Duration::seconds(3),
            ],
            bb: [
                [1.1, -2.2, -3.3, 4.4],
                [5.5, f32::INFINITY, f32::NEG_INFINITY, 8.8],
            ]
            .into(),
            cc: [[[[1]], [[2]], [[3]]]],
            dd: [[[[[10, 20, 30]]], [[[40, 50, 60]]]]],
        };
        Sql()
            .insert_into(Arrays1::table())
            .values([value].iter())
            .write_into(&driver.sql_writer(), &mut query);
        Sql()
            .select(expr!(*))
            .from(Arrays1::table())
            .where_expr(true)
            .write_into(&driver.sql_writer(), &mut query);
        let value = Arrays2 {
            alpha: [1, 2, 3, 4, 5],
            bravo: [[10, 11], [12, 13], [14, 15]],
            charlie: [[[true, false]], [[false, true]]],
            delta: [[[[1.1, 1.2], [2.1, 2.2]]]],
            echo: [[
                [Cow::Borrowed("hello"), Cow::Owned("world".to_string())],
                [Cow::Owned("foo".to_string()), Cow::Borrowed("bar")],
            ]],
        };
        Sql()
            .insert_into(Arrays2::table())
            .values([value].iter())
            .write_into(&driver.sql_writer(), &mut query);
        Sql()
            .select([Arrays2::alpha, Arrays2::bravo, Arrays2::charlie])
            .from(Arrays2::table())
            .where_expr(true)
            .write_into(&driver.sql_writer(), &mut query);
        Sql()
            .select([Arrays2::delta, Arrays2::echo])
            .from(Arrays2::table())
            .where_expr(true)
            .write_into(&driver.sql_writer(), &mut query);
        let rows = executor
            .run(query)
            .try_collect::<Vec<_>>()
            .await?
            .into_iter()
            .filter_map(|v| match v {
                QueryResult::Row(v) => Some(v),
                QueryResult::Affected(..) => None,
            })
            .collect::<Vec<_>>();

        let value = Arrays1::from_row(&rows[0])?;
        assert_eq!(
            value,
            Arrays1 {
                #[cfg(not(feature = "disable-intervals"))]
                aa: [
                    time::Duration::seconds(1),
                    time::Duration::seconds(2),
                    time::Duration::seconds(3),
                ],
                bb: [
                    [1.1, -2.2, -3.3, 4.4],
                    [5.5, f32::INFINITY, f32::NEG_INFINITY, 8.8],
                ]
                .into(),
                cc: [[[[1]], [[2]], [[3]]]],
                dd: [[[[[10, 20, 30]]], [[[40, 50, 60]]]]],
            },
        );
    }
    Ok(())
}
