use crate::silent_logs;
use futures::stream::TryStreamExt;
use std::sync::LazyLock;
use tank::{AsValue, Entity, Executor, Result, Row, Sql, expr};
use time::Month;
use tokio::sync::Mutex;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Entity, Debug, Clone, PartialEq, Eq, Hash)]
pub struct Times {
    pub timestamp_1: time::PrimitiveDateTime,
    pub timestamp_2: chrono::NaiveDateTime,
    pub date_1: time::Date,
    pub date_2: chrono::NaiveDate,
    pub time_1: time::Time,
    pub time_2: chrono::NaiveTime,
}

impl Times {
    fn at(year: i32, month: u8, day: u8, hour: u8, min: u8, sec: u8) -> Self {
        let date_1 =
            time::Date::from_calendar_date(year, Month::try_from(month).unwrap(), day).unwrap();
        let time_1 = time::Time::from_hms(hour, min, sec).unwrap();
        let date_2 = chrono::NaiveDate::from_ymd_opt(year, month as u32, day as u32).unwrap();
        let time_2 = chrono::NaiveTime::from_hms_opt(hour as u32, min as u32, sec as u32).unwrap();
        Self {
            timestamp_1: time::PrimitiveDateTime::new(date_1, time_1),
            timestamp_2: chrono::NaiveDateTime::new(date_2, time_2),
            date_1,
            date_2,
            time_1,
            time_2,
        }
    }
}

pub async fn times(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    // Setup
    silent_logs! {
        Times::drop_table(executor, true, false).await?;
    }
    Times::create_table(executor, false, true).await?;

    let timestamps = [
        Times::at(1980, 1, 1, 0, 0, 0),
        Times::at(1987, 10, 5, 14, 9, 0),
        Times::at(1999, 12, 31, 23, 59, 0),
        Times::at(2025, 1, 1, 0, 0, 0),
        Times::at(1950, 6, 15, 8, 30, 0),
        Times::at(2038, 1, 19, 3, 14, 7),
        Times::at(2025, 7, 19, 9, 42, 0),
        Times::at(2050, 11, 11, 18, 45, 59),
        Times::at(2050, 9, 9, 0, 0, 0),
    ];
    Times::insert_many(executor, &timestamps).await?;

    // Query timestamp_1 with prepared bindings
    let mut query_ts1 = executor
        .prepare(
            Sql()
                .select([Times::timestamp_1])
                .from(Times::table())
                .where_expr(expr!(Times::timestamp_2 > ?))
                .order_by(expr!(Times::timestamp_1 DESC))
                .build(&executor.driver()),
        )
        .await?;
    query_ts1.bind(Times::at(1999, 12, 31, 23, 59, 59).timestamp_1)?;
    let values = executor
        .fetch(&mut query_ts1)
        .and_then(|v| async move {
            time::PrimitiveDateTime::decode_value(
                v.value(0).expect("Could not get the first column"),
            )
            .map(|v| v.to_string())
        })
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        values,
        [
            "2050-11-11 18:45:59.0",
            "2050-09-09 0:00:00.0",
            "2038-01-19 3:14:07.0",
            "2025-07-19 9:42:00.0",
            "2025-01-01 0:00:00.0",
        ]
    );
    query_ts1.clear_bindings()?;
    query_ts1.bind(Times::at(1800, 1, 1, 0, 0, 0).timestamp_1)?;
    let values = executor
        .fetch(&mut query_ts1)
        .and_then(|v| async move {
            chrono::NaiveDateTime::decode_value(v.value(0).expect("Could not get the first column"))
                .map(|v| v.to_string())
        })
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        values,
        [
            "2050-11-11 18:45:59",
            "2050-09-09 00:00:00",
            "2038-01-19 03:14:07",
            "2025-07-19 09:42:00",
            "2025-01-01 00:00:00",
            "1999-12-31 23:59:00",
            "1987-10-05 14:09:00",
            "1980-01-01 00:00:00",
            "1950-06-15 08:30:00",
        ]
    );

    // Query timestamp_2
    let mut query_ts2 = executor
        .prepare(
            Sql()
                .select([Times::timestamp_2])
                .from(Times::table())
                .where_expr(expr!(Times::timestamp_1 <= ?))
                .order_by(expr!(Times::timestamp_2 ASC))
                .build(&executor.driver()),
        )
        .await?;
    query_ts2.bind(Times::at(2025, 1, 1, 0, 0, 0).timestamp_2)?;
    let values = executor
        .fetch(&mut query_ts2)
        .and_then(|v| async move {
            chrono::NaiveDateTime::decode_value(v.value(0).expect("Could not get the first column"))
                .map(|v| v.to_string())
        })
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        values,
        [
            "1950-06-15 08:30:00",
            "1980-01-01 00:00:00",
            "1987-10-05 14:09:00",
            "1999-12-31 23:59:00",
            "2025-01-01 00:00:00",
        ]
    );

    // Query time_1
    let mut query_time = executor
        .prepare(
            Sql()
                .select([Times::time_1])
                .from(Times::table())
                .where_expr(true)
                .order_by(expr!(Times::time_1 DESC))
                .build(&executor.driver()),
        )
        .await?;
    let values = executor
        .fetch(&mut query_time)
        .and_then(|v| async move {
            chrono::NaiveTime::decode_value(v.value(0).expect("Could not get the first column"))
                .map(|v| v.to_string())
        })
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        values,
        [
            "23:59:00", "18:45:59", "14:09:00", "09:42:00", "08:30:00", "03:14:07", "00:00:00",
            "00:00:00", "00:00:00",
        ]
    );

    // Time functions
    let sample = timestamps[5].timestamp_1; // 2038-01-19 03:14:07
    let before = time::OffsetDateTime::now_utc();
    let [(ts_ms, ts, date, sample_ms, y, mo, d, h, mi, s)] = executor
        .fetch(
            Sql()
                .select(expr!(
                    CURRENT_TIMESTAMP_MS(),
                    CURRENT_TIMESTAMP(),
                    CURRENT_DATE(),
                    UNIX_TIMESTAMP_MS(Times::timestamp_1),
                    YEAR(Times::timestamp_1),
                    MONTH(Times::timestamp_1),
                    DAY(Times::timestamp_1),
                    HOUR(Times::timestamp_1),
                    MINUTE(Times::timestamp_1),
                    SECOND(Times::timestamp_1)
                ))
                .from(Times::table())
                .where_expr(expr!(Times::timestamp_1 == #sample))
                .build(&executor.driver()),
        )
        .and_then(|row| async move {
            Ok((
                i128::decode_value(row.value(0).unwrap())?,
                time::OffsetDateTime::decode_value(row.value(1).unwrap())?,
                time::Date::decode_value(row.value(2).unwrap())?,
                i64::decode_value(row.value(3).unwrap())?,
                i32::decode_value(row.value(4).unwrap())?,
                i32::decode_value(row.value(5).unwrap())?,
                i32::decode_value(row.value(6).unwrap())?,
                i32::decode_value(row.value(7).unwrap())?,
                i32::decode_value(row.value(8).unwrap())?,
                i32::decode_value(row.value(9).unwrap())?,
            ))
        })
        .try_collect::<Vec<_>>()
        .await?
        .try_into()
        .expect("Expected 1 row");
    let after = time::OffsetDateTime::now_utc();
    let before_ms = before.unix_timestamp_nanos() / 1_000_000;
    let after_ms = (after.unix_timestamp_nanos() + 999_999) / 1_000_000;
    assert!(
        before_ms <= ts_ms && ts_ms <= after_ms,
        "{before_ms} <= {ts_ms} <= {after_ms}"
    );
    assert!(
        before.unix_timestamp() <= ts.unix_timestamp()
            && ts.unix_timestamp() <= after.unix_timestamp(),
        "{} <= {} <= {}",
        before.unix_timestamp(),
        ts.unix_timestamp(),
        after.unix_timestamp()
    );
    assert!(
        date == before.date() || date == after.date(),
        "CURRENT_DATE {date} not in [{}, {}]",
        before.date(),
        after.date()
    );
    assert_eq!(
        (sample_ms, y, mo, d, h, mi, s),
        (
            (sample.assume_utc().unix_timestamp_nanos() / 1_000_000) as i64,
            2038,
            1,
            19,
            3,
            14,
            7,
        )
    );

    // UTC offsets
    #[derive(Entity, Debug, PartialEq)]
    #[tank(name = "tz_offsets")]
    struct TzOffsets {
        #[tank(primary_key)]
        id: i32,
        ts: time::OffsetDateTime,
    }
    silent_logs! {
        TzOffsets::drop_table(executor, true, false).await?;
    }
    TzOffsets::create_table(executor, true, true).await?;

    let offset_cases = [
        (1, 2025, 6, 15, 14, 30, -5, -30),
        (2, 2025, 6, 15, 20, 15, 5, 45),
        #[cfg(not(feature = "disable-old-dates"))]
        (3, 0, 3, 15, 10, 30, 2, 0),
        #[cfg(not(feature = "disable-old-dates"))]
        (4, -500, 7, 1, 8, 0, -3, 0),
    ];
    for (id, year, month, day, h, m, oh, om) in offset_cases {
        let entity = TzOffsets {
            id,
            ts: time::OffsetDateTime::new_in_offset(
                time::Date::from_calendar_date(year, Month::try_from(month).unwrap(), day).unwrap(),
                time::Time::from_hms(h, m, 0).unwrap(),
                time::UtcOffset::from_hms(oh, om, 0).unwrap(),
            ),
        };
        entity.save(executor).await?;
        let found = TzOffsets::find_one(executor, expr!(TzOffsets::id == #id))
            .await?
            .expect("TzOffsets entity not found");
        assert_eq!(found.ts.unix_timestamp(), entity.ts.unix_timestamp());
    }
    Ok(())
}
