use crate::silent_logs;
use std::{pin::pin, sync::LazyLock};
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

    // Filter column vector basec on captured value
    let min = 2_i32;
    let filtered = pin!(
        executor
            .fetch(
                Sql()
                    .select(cols!(FILTER(LambdaItem::values, |x| x >= #min)))
                    .from(LambdaItem::table())
                    .where_expr(expr!(LambdaItem::id == 1))
                    .build(&executor.driver()),
            )
            .and_then(|row| async move { Ok(Vec::<i32>::decode_value(row.value(0))?) })
    )
    .try_next()
    .await?
    .unwrap_or_default();
    assert_eq!(filtered, [2, 5, 12]);

    // Filter column vector based on a prepared parameter
    let mut query = executor
        .prepare(
            Sql()
                .select(cols!(FILTER(LambdaItem::values, |x| x >= ?)))
                .from(LambdaItem::table())
                .where_expr(expr!(LambdaItem::id == ?))
                .build(&executor.driver()),
        )
        .await?;

    {
        query.bind(-1)?;
        query.bind(1)?;
        let filtered = pin!(
            executor
                .fetch(&mut query)
                .and_then(|row| async move { Ok(Vec::<i32>::decode_value(row.value(0))?) })
        )
        .try_next()
        .await?
        .unwrap_or_default();
        assert_eq!(filtered, [0, 2, 5, 12]);
    }
    query.clear_bindings()?;
    {
        query.bind(10)?;
        query.bind(3)?;
        let filtered = pin!(
            executor
                .fetch(&mut query)
                .and_then(|row| async move { Ok(Vec::<i32>::decode_value(row.value(0))?) })
        )
        .try_next()
        .await?
        .unwrap_or_default();
        assert_eq!(filtered, [15]);
    }
    query.clear_bindings()?;
    {
        query.bind(100)?;
        query.bind(2)?;
        let filtered = pin!(
            executor
                .fetch(&mut query)
                .and_then(|row| async move { Ok(Vec::<i32>::decode_value(row.value(0))?) })
        )
        .try_next()
        .await?
        .unwrap_or_default();
        assert!(filtered.is_empty());
    }
    query.clear_bindings()?;
    {
        query.bind(0)?;
        query.bind(2)?;
        let filtered = pin!(
            executor
                .fetch(&mut query)
                .and_then(|row| async move { Ok(Vec::<i32>::decode_value(row.value(0))?) })
        )
        .try_next()
        .await?
        .unwrap_or_default();
        assert_eq!(filtered, [1, 2, 3]);
    }

    // Compose TRANSFORM and FILTER
    let factor_value = pin!(
        executor
            .fetch(
                Sql()
                    .select(cols!(
                        LambdaItem::factor,
                        TRANSFORM(
                            FILTER(LambdaItem::values, |v| v >= 3),
                            |v| LambdaItem::factor * v
                        )
                    ))
                    .from(LambdaItem::table())
                    .where_expr(expr!(LambdaItem::id == 3))
                    .build(&executor.driver()),
            )
            .and_then(|row| async move {
                Ok((
                    i32::decode_value(row.value(0))?,
                    Vec::<i32>::decode_value(row.value(1))?,
                ))
            })
    )
    .try_next()
    .await?
    .unwrap_or_default();
    assert_eq!(factor_value, (10, vec![40, 150]));

    Ok(())
}
