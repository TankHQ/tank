#![allow(dead_code)]
#![allow(unused_imports)]
use crate::silent_logs;
use futures::stream::{StreamExt, TryStreamExt};
use std::{pin::pin, sync::LazyLock, time::Duration};
use tank::{
    AnyQuery, Context, Driver, Entity, Executor, Fragment, Interval, QueryResult, RawQuery, Result,
    RowsAffected, Sql, SqlValueWriter, SqlWriter, Value, expr,
};
use tokio::sync::Mutex;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Entity)]
struct Intervals {
    #[tank(primary_key)]
    pk: u32,
    first: time::Duration,
    second: Interval,
    third: Duration,
}

pub async fn interval(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    // Setup
    silent_logs! {
        Intervals::drop_table(executor, true, false).await?;
    }
    Intervals::create_table(executor, true, true).await?;

    Intervals::insert_one(
        executor,
        &Intervals {
            pk: 1,
            first: Default::default(),
            second: Default::default(),
            third: Default::default(),
        },
    )
    .await?;
    let value = Intervals::find_one(executor, true)
        .await?
        .expect("Missing zero interval row");
    assert_eq!(value.pk, 1);
    assert_eq!(value.first, time::Duration::default());
    assert_eq!(value.second, Interval::default());
    assert_eq!(value.third, Duration::default());
    Intervals::delete_many(executor, true).await?;

    let unnormalized_zero = Interval {
        months: 0,
        days: 1,
        nanos: -Interval::NANOS_IN_DAY as _,
    };
    Intervals::insert_one(
        executor,
        &Intervals {
            pk: 1,
            first: time::Duration::default(),
            second: unnormalized_zero,
            third: Duration::default(),
        },
    )
    .await?;
    let value = Intervals::find_one(executor, expr!(Intervals::pk == 1))
        .await?
        .expect("Missing unnormalized zero interval row");
    assert_eq!(value.second, Interval::ZERO);
    Intervals::delete_many(executor, true).await?;

    Intervals::insert_one(
        executor,
        &Intervals {
            pk: 2,
            first: time::Duration::minutes(1) + time::Duration::days(1),
            #[cfg(not(feature = "disable-large-intervals"))]
            second: Interval::from_years(1_000),
            #[cfg(feature = "disable-large-intervals")]
            second: Interval::from_mins(5) + Interval::from_secs(24) + Interval::from_millis(33),
            third: Duration::from_micros(1) + Duration::from_hours(6),
        },
    )
    .await?;
    let value = Intervals::find_one(executor, true)
        .await?
        .expect("There was no interval inserted in the table intervals");
    assert_eq!(value.pk, 2);
    assert_eq!(value.first, time::Duration::minutes(1 + 24 * 60));
    #[cfg(not(feature = "disable-large-intervals"))]
    assert_eq!(value.second, Interval::from_months(1_000 * 12));
    #[cfg(feature = "disable-large-intervals")]
    assert_eq!(
        value.second,
        Interval::from_mins(5) + Interval::from_secs(24) + Interval::from_millis(33)
    );
    assert_eq!(value.third, Duration::from_micros(1 + 6 * 3600 * 1_000_000));
    Intervals::delete_many(executor, true).await?;

    Intervals::insert_one(
        executor,
        &Intervals {
            pk: 3,
            #[cfg(not(feature = "disable-large-intervals"))]
            first: time::Duration::weeks(52) + time::Duration::hours(3),
            #[cfg(feature = "disable-large-intervals")]
            first: time::Duration::weeks(1) + time::Duration::seconds(1),
            second: Interval::from_days(-11),
            third: Duration::from_micros(999_999_999),
        },
    )
    .await?;
    let mut value = Intervals::find_one(executor, true)
        .await?
        .expect("Missing large interval row");
    assert_eq!(value.pk, 3);
    #[cfg(not(feature = "disable-large-intervals"))]
    assert_eq!(
        value.first,
        time::Duration::weeks(52) + time::Duration::hours(3)
    );
    #[cfg(feature = "disable-large-intervals")]
    assert_eq!(
        value.first,
        time::Duration::weeks(1) + time::Duration::seconds(1),
    );
    assert_eq!(value.second, -Interval::from_days(11));
    assert_eq!(value.third, Duration::from_micros(999_999_999));
    value.third += Duration::from_micros(1);

    Intervals::insert_one(
        executor,
        &Intervals {
            pk: 6,
            first: time::Duration::seconds(-1),
            second: -Interval::from_mins(30),
            third: Duration::from_millis(500),
        },
    )
    .await?;
    let value = Intervals::find_one(executor, expr!(Intervals::pk == 6))
        .await?
        .expect("Missing sub-hour negative interval row");
    assert_eq!(value.pk, 6);
    assert_eq!(value.first, time::Duration::seconds(-1));
    assert_eq!(value.second, -Interval::from_mins(30));
    assert_eq!(value.third, Duration::from_millis(500));
    Intervals::delete_many(executor, expr!(Intervals::pk == 6)).await?;

    {
        let writer = executor.driver().sql_writer();
        for interval in [
            Interval::new(i32::MAX, 0, 0),
            Interval::new(i32::MIN, 0, 0),
            Interval::new(0, i32::MAX, i64::MAX),
            Interval::new(0, i32::MIN, i64::MIN),
            Interval::new(i32::MIN, i32::MIN, i64::MIN),
        ] {
            let mut out = AnyQuery::default();
            writer.write_value(
                &mut Context::new(Fragment::None, false),
                &mut out,
                &Value::Interval(Some(interval)),
            );
            assert!(
                !out.as_str().is_empty(),
                "Large interval {interval:?} produced no output"
            );
        }
    }

    // Multiple statements
    #[cfg(not(feature = "disable-multiple-statements"))]
    {
        let driver = executor.driver();
        let mut query = AnyQuery::default();
        Sql()
            .delete_from(Intervals::table())
            .where_expr(true)
            .write_into(&driver.sql_writer(), &mut query);
        Sql()
            .insert_into(Intervals::table())
            .values(&[
                Intervals {
                    pk: 4,
                    first: time::Duration::weeks(4) + time::Duration::hours(5),
                    #[cfg(not(feature = "disable-large-intervals"))]
                    second: Interval::from_years(20_000) + Interval::from_millis(300),
                    #[cfg(feature = "disable-large-intervals")]
                    second: Interval::from_hours(3) + Interval::from_millis(300),
                    third: Duration::from_secs(0),
                },
                Intervals {
                    pk: 5,
                    first: time::Duration::minutes(20) + time::Duration::milliseconds(1),
                    second: Interval::from_months(4) + Interval::from_days(2),
                    third: Duration::from_nanos(5000),
                },
            ])
            .write_into(&driver.sql_writer(), &mut query);
        Sql()
            .select(Intervals::columns())
            .from(Intervals::table())
            .where_expr(true)
            .write_into(&driver.sql_writer(), &mut query);
        let mut stream = pin!(executor.run(query));

        // DELETE
        let Some(QueryResult::Affected(RowsAffected { rows_affected, .. })) =
            stream.try_next().await?
        else {
            panic!("Could not get the result of deleting the rows")
        };
        if let Some(rows_affected) = rows_affected {
            assert_eq!(rows_affected, 1);
        }

        // INSERT
        let Some(QueryResult::Affected(RowsAffected { rows_affected, .. })) =
            stream.try_next().await?
        else {
            panic!("Could not get the result of inserting the rows")
        };
        if let Some(rows_affected) = rows_affected {
            assert_eq!(rows_affected, 2);
        }

        // SELECT
        let mut intervals = Vec::new();
        let Some(QueryResult::Row(row)) = stream.try_next().await? else {
            panic!("Could not get the result of selecting the rows")
        };
        intervals.push(Intervals::from_row(row)?);
        let Some(QueryResult::Row(row)) = stream.try_next().await? else {
            panic!("Could not get the result of selecting the rows")
        };
        intervals.push(Intervals::from_row(row)?);
        assert!(stream.try_next().await?.is_none());
        intervals.sort_by(|a, b| Ord::cmp(&a.pk, &b.pk));

        // Row 1
        let interval = &intervals[0];
        assert_eq!(interval.pk, 4);
        assert_eq!(interval.first, time::Duration::hours(4 * 7 * 24 + 5));
        #[cfg(not(feature = "disable-large-intervals"))]
        assert_eq!(
            interval.second,
            Interval::from_months(20000 * 12) + Interval::from_micros(300_000)
        );
        #[cfg(feature = "disable-large-intervals")]
        assert_eq!(
            interval.second,
            Interval::from_hours(3) + Interval::from_millis(300),
        );
        assert_eq!(interval.third, Duration::ZERO);

        // Row 2
        let interval = &intervals[1];
        assert_eq!(interval.pk, 5);
        assert_eq!(interval.first, time::Duration::milliseconds(1200001));
        assert_eq!(
            interval.second,
            Interval::from_months(4) + Interval::from_hours(48)
        );
        assert_eq!(interval.third, Duration::from_nanos(5000));
    }
    Ok(())
}
