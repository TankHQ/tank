use crate::silent_logs;
use rust_decimal::Decimal;
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr},
    sync::LazyLock,
};
#[cfg(not(feature = "disable-intervals"))]
use tank::Interval;
use tank::{Entity, Executor, FixedDecimal, Result, expr};
use time::{Date, Duration, Month, Time};
use tokio::sync::Mutex;
#[cfg(not(feature = "disable-multiple-statements"))]
use {
    futures::stream::TryStreamExt,
    std::pin::pin,
    tank::{AnyQuery, Driver, QueryResult, RowsAffected, Sql},
};

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Clone, Entity)]
struct Limits {
    #[tank(primary_key)]
    id: usize,
    boolean: bool,
    int8: i8,
    uint8: u8,
    int16: i16,
    uint16: u16,
    int32: i32,
    uint32: u32,
    int64: i64,
    #[cfg(not(feature = "disable-large-integers"))]
    uint64: u64,
    #[cfg(not(feature = "disable-large-integers"))]
    int128: i128,
    #[cfg(not(feature = "disable-large-integers"))]
    uint128: u128,
    float32: f32,
    float64: f64,
    time: Time,
    date: Date,
    ipv4: IpAddr,
    ipv6: IpAddr,
    decimal: FixedDecimal<38, 9>,
    #[cfg(not(feature = "disable-intervals"))]
    interval: Interval,
}

impl Limits {
    const F32_MAX: f32 = 3.4e+38_f32;

    fn decimal(value: &str) -> FixedDecimal<38, 9> {
        value
            .parse::<Decimal>()
            .unwrap_or_else(|e| panic!("Cannot parse `{value}` as Decimal: {e}"))
            .into()
    }

    fn minimals() -> Self {
        Self {
            id: 1,
            boolean: false,
            int8: -127,
            uint8: 0,
            int16: i16::MIN,
            uint16: 0,
            int32: i32::MIN,
            uint32: 0,
            int64: i64::MIN,
            #[cfg(not(feature = "disable-large-integers"))]
            uint64: 0,
            #[cfg(not(feature = "disable-large-integers"))]
            int128: i128::MIN,
            #[cfg(not(feature = "disable-large-integers"))]
            uint128: 0,
            float32: f32::MIN_POSITIVE,
            float64: if cfg!(feature = "disable-infinity") {
                f64::MIN
            } else {
                f64::NEG_INFINITY
            },
            time: Time::MIDNIGHT,
            date: Date::from_calendar_date(
                if cfg!(feature = "disable-old-dates") {
                    1970
                } else {
                    -2000
                },
                Month::January,
                1,
            )
            .expect("Min date must be valid"),
            ipv4: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            ipv6: IpAddr::V6(Ipv6Addr::UNSPECIFIED),
            decimal: Self::decimal(if cfg!(feature = "disable-large-decimals") {
                "-123456789012345"
            } else {
                "-79228162514264337593.543950335"
            }),
            #[cfg(not(feature = "disable-intervals"))]
            interval: Interval::from_micros(1),
        }
    }

    fn maximals() -> Self {
        Self {
            id: 2,
            boolean: true,
            int8: i8::MAX,
            uint8: u8::MAX,
            int16: i16::MAX,
            uint16: u16::MAX,
            int32: i32::MAX,
            uint32: u32::MAX,
            int64: i64::MAX,
            #[cfg(not(feature = "disable-large-integers"))]
            uint64: u64::MAX,
            #[cfg(not(feature = "disable-large-integers"))]
            int128: i128::MAX,
            #[cfg(not(feature = "disable-large-integers"))]
            uint128: u128::MAX,
            float32: Self::F32_MAX,
            float64: if cfg!(feature = "disable-infinity") {
                f64::MAX
            } else {
                f64::INFINITY
            },
            time: Time::from_hms_micro(23, 59, 59, 999_999).expect("Max time must be valid"),
            date: if cfg!(feature = "disable-large-dates") {
                Date::from_calendar_date(2149, Month::June, 6)
            } else {
                Date::from_calendar_date(9999, Month::December, 31)
            }
            .expect("Max date must be valid"),
            ipv4: IpAddr::V4(Ipv4Addr::BROADCAST),
            ipv6: IpAddr::V6(Ipv6Addr::new(
                0xffff, 0xffff, 0xffff, 0xffff, 0xffff, 0xffff, 0xffff, 0xffff,
            )),
            decimal: Self::decimal(if cfg!(feature = "disable-large-decimals") {
                "123456789012345"
            } else {
                "79228162514264337593.543950335"
            }),
            #[cfg(not(feature = "disable-intervals"))]
            interval: if cfg!(feature = "disable-large-intervals") {
                Interval::from_days(31) + Interval::from_mins(5)
            } else {
                Interval::from_years(1_000_000)
            },
        }
    }

    fn assert_matches(&self, expected: &Self) {
        assert_eq!(self.id, expected.id);
        assert_eq!(self.boolean, expected.boolean);
        assert_eq!(self.int8, expected.int8);
        assert_eq!(self.uint8, expected.uint8);
        assert_eq!(self.int16, expected.int16);
        assert_eq!(self.uint16, expected.uint16);
        assert_eq!(self.int32, expected.int32);
        assert_eq!(self.uint32, expected.uint32);
        assert_eq!(self.int64, expected.int64);
        #[cfg(not(feature = "disable-large-integers"))]
        {
            assert_eq!(self.uint64, expected.uint64);
            assert_eq!(self.int128, expected.int128);
            assert_eq!(self.uint128, expected.uint128);
        }
        assert!((self.float32 - expected.float32).abs() < 0.0001);
        assert_eq!(self.float64, expected.float64);
        assert!((self.time - expected.time).abs() < Duration::milliseconds(1));
        assert_eq!(self.date, expected.date);
        assert_eq!(self.ipv4, expected.ipv4);
        assert_eq!(self.ipv6, expected.ipv6);
        assert_eq!(self.decimal.0, expected.decimal.0);
        #[cfg(not(feature = "disable-intervals"))]
        assert_eq!(self.interval, expected.interval);
    }
}

pub async fn limits(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    silent_logs! {
        Limits::drop_table(executor, true, false).await?;
    }
    Limits::create_table(executor, true, true).await?;

    let minimals = Limits::minimals();
    let maximals = Limits::maximals();

    // Minimals and maximals
    for expected in [&minimals, &maximals] {
        let id = expected.id;
        Limits::delete_many(executor, expr!(id == #id)).await?;
        Limits::insert_one(executor, expected).await?;
        let loaded = Limits::find_one(executor, expr!(Limits::id == #id))
            .await?
            .expect("Failed to find inserted limits row");
        loaded.assert_matches(expected);
    }
    Limits::delete_many(executor, expr!(Limits::id == 1)).await?;

    // Small negative i128 values (tests sign-extension when varint is fewer than 16 bytes)
    #[cfg(not(feature = "disable-large-integers"))]
    for (id, value) in [(10, -1), (11, -128), (12, -1000), (13, -100_000)] {
        Limits::delete_many(executor, expr!(id == #id)).await?;
        let entry = Limits {
            id,
            int128: value,
            ..minimals.clone()
        };
        Limits::insert_one(executor, &entry).await?;
        let loaded = Limits::find_one(executor, expr!(id == #id))
            .await?
            .expect("Failed to find small negative i128 row");
        assert_eq!(loaded.int128, value);
        Limits::delete_many(executor, expr!(id == #id)).await?;
    }

    // Multiple statements
    #[cfg(not(feature = "disable-multiple-statements"))]
    {
        let writer = executor.driver().sql_writer();
        let mut query = AnyQuery::default();
        Sql()
            .delete_from(Limits::table())
            .where_expr(true)
            .write_into(&writer, &mut query);
        Sql()
            .insert_into(Limits::table())
            .values([&minimals, &maximals])
            .write_into(&writer, &mut query);
        Sql()
            .select(Limits::columns())
            .from(Limits::table())
            .where_expr(expr!(!Limits::boolean))
            .write_into(&writer, &mut query);
        Sql()
            .select(Limits::columns())
            .from(Limits::table())
            .where_expr(expr!(Limits::boolean))
            .write_into(&writer, &mut query);

        let mut stream = pin!(executor.run(query));
        for expected_affected in [1, 2] {
            let Some(QueryResult::Affected(RowsAffected { rows_affected, .. })) =
                stream.try_next().await?
            else {
                panic!("Expected affected count from multi-statement batch");
            };
            if let Some(count) = rows_affected {
                assert_eq!(count, expected_affected);
            }
        }
        for expected in [&minimals, &maximals] {
            let Some(QueryResult::Row(row)) = stream.try_next().await? else {
                panic!("Expected row from multi-statement batch");
            };
            Limits::from_row(row)?.assert_matches(expected);
        }
    }

    Ok(())
}
