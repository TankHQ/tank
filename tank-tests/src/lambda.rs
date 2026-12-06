use crate::silent_logs;
use std::{collections::BTreeSet, sync::LazyLock};
use tank::{AsValue, Entity, Executor, Result, Row, Sql, cols, expr, stream::TryStreamExt};
use tokio::sync::Mutex;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Entity, Debug, PartialEq)]
#[tank(name = "lambda_items")]
pub struct LambdaItem {
    #[tank(primary_key)]
    pub id: i32,
    pub factor: i32,
    pub values: Vec<i32>,
}

pub async fn lambda(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    silent_logs! {
        LambdaItem::drop_table(executor, true, false).await?;
    }
    LambdaItem::create_table(executor, true, false).await?;
    LambdaItem::insert_many(
        executor,
        &[
            LambdaItem {
                id: 1,
                factor: 2,
                values: vec![-3, 0, 2, 5, 12],
            },
            LambdaItem {
                id: 2,
                factor: 3,
                values: vec![1, 2, 3],
            },
            LambdaItem {
                id: 3,
                factor: 10,
                values: vec![-1, 4, 15],
            },
        ],
    )
    .await?;

    // Filter a column's elements with a lambda capturing a runtime value
    let min = 2_i32;
    let mut rows = executor
        .fetch(
            Sql()
                .select(cols!(
                    LambdaItem::id,
                    FILTER(LambdaItem::values, |x| x > #min) as values
                ))
                .from(LambdaItem::table())
                .build(&executor.driver()),
        )
        .and_then(|row| async move {
            Ok((
                i32::decode_value(row.value(0).unwrap())?,
                Vec::<i32>::decode_value(row.value(1).unwrap())?,
            ))
        })
        .try_collect::<Vec<_>>()
        .await?;
    rows.sort();
    assert_eq!(rows, [(1, vec![5, 12]), (2, vec![3]), (3, vec![4, 15])]);

    // Filter rows in WHERE using a lambda over a column value
    let ids = LambdaItem::find_many(
        executor,
        expr!(FILTER(LambdaItem::values, |x| x > 10) != []),
        None,
    )
    .map_ok(|item| item.id)
    .try_collect::<BTreeSet<_>>()
    .await?;
    assert_eq!(ids, BTreeSet::from([1, 3]));

    // Compose TRANSFORM over FILTER, referencing another column of the same row
    let mut scaled = executor
        .fetch(
            Sql()
                .select(cols!(
                    LambdaItem::id,
                    TRANSFORM(
                        FILTER(LambdaItem::values, |x| x > 0 && x < 10),
                        |x| x * LambdaItem::factor
                    ) as scaled
                ))
                .from(LambdaItem::table())
                .build(&executor.driver()),
        )
        .and_then(|row| async move {
            Ok((
                i32::decode_value(row.value(0).unwrap())?,
                Vec::<i32>::decode_value(row.value(1).unwrap())?,
            ))
        })
        .try_collect::<Vec<_>>()
        .await?;
    scaled.sort();
    assert_eq!(scaled, [(1, vec![4, 10]), (2, vec![3, 6, 9]), (3, vec![40])]);

    // Lambda body containing a CASE expression
    let mut clamped = executor
        .fetch(
            Sql()
                .select(cols!(
                    LambdaItem::id,
                    TRANSFORM(LambdaItem::values, |x| if x > 0 { x } else { 0 }) as clamped
                ))
                .from(LambdaItem::table())
                .where_expr(expr!(LambdaItem::id == 1))
                .build(&executor.driver()),
        )
        .and_then(|row| async move {
            Ok((
                i32::decode_value(row.value(0).unwrap())?,
                Vec::<i32>::decode_value(row.value(1).unwrap())?,
            ))
        })
        .try_collect::<Vec<_>>()
        .await?;
    clamped.sort();
    assert_eq!(clamped, [(1, vec![0, 0, 2, 5, 12])]);

    Ok(())
}
