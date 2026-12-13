#![allow(unused_imports, unused_variables)]
use crate::{
    CREW, Crew, CrewColumnTrait, Operator, OperatorColumnTrait, RadioLog, RadioLogColumnTrait,
    crew_queries, silent_logs,
};
use futures::stream::{StreamExt, TryStreamExt};
use std::sync::LazyLock;
use tank::{
    Action, AnyQuery, AsValue, BinaryOp, BinaryOpType, BoxQueryBuilder, ColumnDef, ColumnRef,
    Driver, Entity, Executor, Expression, Order, Ordered, QueryResult, Result, Row, RowOwned, Sql,
    expr,
};
use time::{Date, Month, OffsetDateTime, Time, UtcOffset, macros::date};
use tokio::sync::Mutex;
use uuid::Uuid;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

async fn fetch_crew(
    executor: &mut impl Executor<Driver: 'static>,
    select: &BoxQueryBuilder,
) -> Result<Vec<Crew>> {
    let mut crew = executor
        .fetch(select)
        .and_then(|row| async { Crew::from_row(row) })
        .try_collect::<Vec<_>>()
        .await?;
    crew.sort_by_key(|member| member.id);
    Ok(crew)
}

/// Executes the driver agnostic [`crew_queries`] one at a time, then exercises the full query builder surface.
pub async fn query_builder(executor: &mut impl Executor<Driver: 'static>) -> Result<()> {
    let _lock = MUTEX.lock().await;

    let [
        drop_table,
        create_table,
        insert,
        select,
        update,
        insert_more,
        delete,
    ] = crew_queries();

    silent_logs! {
        executor.execute(&drop_table).await?;
    }
    executor.execute(&create_table).await?;

    let result = executor.execute(&insert).await?;
    if let Some(affected) = result.rows_affected {
        assert_eq!(affected, 3);
    }
    assert_eq!(fetch_crew(executor, &select).await?, CREW[..3]);

    #[cfg(not(feature = "disable-updates"))]
    let expected = {
        let result = executor.execute(&update).await?;
        if let Some(affected) = result.rows_affected {
            assert_eq!(affected, 1);
        }
        let mut expected = CREW.to_vec();
        expected[1].rank = 10;
        assert_eq!(fetch_crew(executor, &select).await?, expected[..3]);
        expected
    };
    #[cfg(feature = "disable-updates")]
    let expected = {
        let _ = update;
        CREW.to_vec()
    };

    let result = executor.execute(&insert_more).await?;
    if let Some(affected) = result.rows_affected {
        assert_eq!(affected, 2);
    }
    assert_eq!(fetch_crew(executor, &select).await?, expected);

    let result = executor.execute(&delete).await?;
    if let Some(affected) = result.rows_affected {
        assert_eq!(affected, 5);
    }
    assert!(fetch_crew(executor, &select).await?.is_empty());

    // Schema & table DDL without an Entity.
    silent_logs! {
        executor
            .execute(
                Sql()
                    .drop_table(("operations", "radio_gear"))
                    .if_exists()
                    .build(&executor.driver()),
            )
            .await?;
        executor
            .execute(
                Sql()
                    .drop_table(("operations", "radio_log_archive"))
                    .if_exists()
                    .build(&executor.driver()),
            )
            .await?;
        RadioLog::drop_table(executor, true, false).await?;
        Operator::drop_table(executor, true, false).await?;
    }

    // #region schema-create-table
    let driver = executor.driver();

    executor
        .execute(
            Sql()
                .create_schema("operations")
                .if_not_exists()
                .build(&driver),
        )
        .await?;

    executor
        .execute(
            Sql()
                .create_table(Operator::table())
                .if_not_exists()
                .build(&driver),
        )
        .await?;
    executor
        .execute(
            Sql()
                .create_table(RadioLog::table())
                .if_not_exists()
                .build(&driver),
        )
        .await?;

    executor
        .execute(
            Sql()
                .create_table(("operations", "radio_gear"))
                .if_not_exists()
                .columns([
                    ColumnDef::from_type::<Uuid>("id").primary_key(),
                    ColumnDef::from_type::<String>("callsign")
                        .type_override("mysql", "VARCHAR(64)")
                        .type_override("mariadb", "VARCHAR(64)")
                        .unique(),
                    ColumnDef::from_type::<String>("sector")
                        .type_override("mysql", "VARCHAR(32)")
                        .type_override("mariadb", "VARCHAR(32)"),
                    ColumnDef::from_type::<i32>("slot").default_value(1_i64),
                    ColumnDef::from_type::<String>("notes").nullable(true),
                    ColumnDef::from_type::<Uuid>("operator_id").references(Operator::id),
                ])
                .unique(["sector", "slot"])
                .build(&driver),
        )
        .await?;
    // #endregion schema-create-table

    // #region drop-table
    executor
        .execute(
            Sql()
                .drop_table(("operations", "radio_gear"))
                .if_exists()
                .build(&driver),
        )
        .await?;
    // #endregion drop-table

    // Composite primary key built from runtime ColumnDefs in explicit key order.
    silent_logs! {
        executor
            .execute(
                Sql()
                    .drop_table(("operations", "sector_watch"))
                    .if_exists()
                    .build(&driver),
            )
            .await?;
    }
    // #region create-composite
    executor
        .execute(
            Sql()
                .create_table(("operations", "sector_watch"))
                .if_not_exists()
                .columns([
                    ColumnDef::from_type::<i32>("unit_id"),
                    ColumnDef::from_type::<String>("region")
                        .type_override("mysql", "VARCHAR(32)")
                        .type_override("mariadb", "VARCHAR(32)"),
                    ColumnDef::from_type::<i32>("shift").clustering_key(),
                    ColumnDef::from_type::<bool>("active").default_value(true),
                ])
                // Explicit order: ("region", "unit_id", "shift")
                .primary_key(["region", "unit_id", "shift"])
                .build(&driver),
        )
        .await?;
    // #endregion create-composite
    executor
        .execute(
            Sql()
                .drop_table(("operations", "sector_watch"))
                .if_exists()
                .build(&driver),
        )
        .await?;

    // Entity inserts: slices, arrays, filtered iterators, mapped iterators, upserts.
    let steel = Operator {
        id: Uuid::new_v4(),
        callsign: "SteelHammer".into(),
        service_rank: "Major".into(),
        enlisted: date!(2015 - 06 - 20),
        is_certified: true,
    };
    let viper = Operator {
        id: Uuid::new_v4(),
        callsign: "Viper".into(),
        service_rank: "Sgt".into(),
        enlisted: date!(2019 - 11 - 01),
        is_certified: true,
    };
    let rook = Operator {
        id: Uuid::new_v4(),
        callsign: "Rook".into(),
        service_rank: "Pvt".into(),
        enlisted: date!(2023 - 01 - 15),
        is_certified: false,
    };
    let tx_base = OffsetDateTime::new_in_offset(
        Date::from_calendar_date(2025, Month::November, 4).unwrap(),
        Time::from_hms(19, 45, 0).unwrap(),
        UtcOffset::UTC,
    );

    // #region insert-entities
    // 1. Array of references (zero-copy, no Clone required)
    executor
        .execute(
            Sql()
                .insert_into(Operator::table())
                .values([&steel, &viper, &rook])
                .build(&driver),
        )
        .await?;

    // 2. Filtered iterator over an existing slice
    let candidate_logs = [
        RadioLog {
            id: Uuid::new_v4(),
            operator: steel.id,
            message: "Heavy armor spotted, grid 4C.".into(),
            unit_callsign: "Alpha-1".into(),
            transmission_time: tx_base,
            signal_strength: -45,
        },
        RadioLog {
            id: Uuid::new_v4(),
            operator: viper.id,
            message: "Static interference.".into(),
            unit_callsign: "Bravo-2".into(),
            transmission_time: tx_base,
            signal_strength: -95,
        },
        RadioLog {
            id: Uuid::new_v4(),
            operator: viper.id,
            message: "Perimeter secure.".into(),
            unit_callsign: "Bravo-2".into(),
            transmission_time: tx_base,
            signal_strength: -52,
        },
    ];
    executor
        .execute(
            Sql()
                .insert_into(RadioLog::table())
                .values(
                    candidate_logs
                        .iter()
                        .filter(|log| log.signal_strength > -80),
                )
                .build(&driver),
        )
        .await?;

    // 3. Mapped iterator generating owned entities on the fly
    let op_id = steel.id;
    executor
        .execute(
            Sql()
                .insert_into(RadioLog::table())
                .values((1..=3_i8).map(|seq| RadioLog {
                    id: Uuid::new_v4(),
                    operator: op_id,
                    message: format!("Status ping #{seq}"),
                    unit_callsign: "Alpha-1".into(),
                    transmission_time: tx_base,
                    signal_strength: -40 - seq * 5,
                }))
                .build(&driver),
        )
        .await?;
    // #endregion insert-entities

    let total_logs = RadioLog::find_many(executor, true, None)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(total_logs.len(), 5);

    // #region insert-upsert
    let promoted = Operator {
        service_rank: "Colonel".into(),
        ..steel
    };
    executor
        .execute(
            Sql()
                .insert_into(Operator::table())
                .values([&promoted])
                .update()
                .build(&driver),
        )
        .await?;
    // #endregion insert-upsert

    let loaded = Operator::find_one(executor, promoted.primary_key_expr())
        .await?
        .expect("Promoted operator should exist");
    assert_eq!(loaded.service_rank, "Colonel");

    // #region insert-explicit
    let extra_id = Uuid::new_v4();
    let op_id = viper.id;
    executor
        .execute(
            Sql()
                .insert_into(RadioLog::table())
                .columns([
                    RadioLog::id,
                    RadioLog::operator,
                    RadioLog::message,
                    RadioLog::unit_callsign,
                    RadioLog::transmission_time,
                    RadioLog::signal_strength,
                ])
                .values([[
                    extra_id.as_value(),
                    op_id.as_value(),
                    "Manual relay".as_value(),
                    "Bravo-2".as_value(),
                    tx_base.as_value(),
                    (-48_i8).as_value(),
                ]])
                .build(&driver),
        )
        .await?;
    // #endregion insert-explicit

    let extra = RadioLog::find_one(executor, expr!(RadioLog::id == #extra_id)).await?;
    assert_eq!(extra.map(|l| l.message), Some("Manual relay".into()));

    // INSERT ... SELECT into an archive table cloned from RadioLog's TableRef.
    #[cfg(not(feature = "disable-insert-select"))]
    {
        // #region insert-select
        let mut archive = RadioLog::table().clone();
        archive.name = "radio_log_archive".into();
        executor
            .execute(Sql().create_table(&archive).if_not_exists().build(&driver))
            .await?;

        executor
            .execute(
                Sql()
                    .insert_into(&archive)
                    .columns(RadioLog::columns())
                    .select(RadioLog::columns())
                    .from(RadioLog::table())
                    .where_expr(expr!(RadioLog::signal_strength >= -50))
                    .build(&driver),
            )
            .await?;
        // #endregion insert-select

        let archived = executor
            .fetch(Sql().select([RadioLog::id]).from(&archive).build(&driver))
            .map_ok(Row::into_owned)
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(archived.len(), 4);

        executor
            .execute(Sql().drop_table(&archive).if_exists().build(&driver))
            .await?;
    }

    // SELECT projections, GROUP BY / HAVING / ORDER BY / LIMIT / OFFSET.
    #[cfg(all(not(feature = "disable-groups"), not(feature = "disable-ordering")))]
    {
        // #region select-clauses
        #[derive(Entity)]
        struct UnitSummary {
            unit_callsign: String,
            transmissions: i64,
        }

        let summaries: Vec<UnitSummary> = executor
            .fetch(
                Sql()
                    .select(expr!(
                        RadioLog::unit_callsign,
                        COUNT(*) as transmissions,
                    ))
                    .from(RadioLog::table())
                    .where_expr(expr!(RadioLog::signal_strength > -70))
                    .group_by(RadioLog::unit_callsign)
                    .having(expr!(COUNT(*) >= 2))
                    .order_by(expr!(COUNT(*) DESC, RadioLog::unit_callsign ASC))
                    .limit(Some(10))
                    .offset(Some(0))
                    .build(&driver),
            )
            .and_then(|row| async { UnitSummary::from_row(row) })
            .try_collect()
            .await?;
        // #endregion select-clauses
        assert_eq!(summaries.len(), 2);
        assert_eq!(summaries[0].unit_callsign, "Alpha-1");
        assert_eq!(summaries[0].transmissions, 4);
        assert_eq!(summaries[1].unit_callsign, "Bravo-2");
        assert_eq!(summaries[1].transmissions, 2);

        // #region select-projections
        // Distinct units using a single column directly
        let units: Vec<String> = executor
            .fetch(
                Sql()
                    .select(RadioLog::unit_callsign)
                    .distinct()
                    .from(RadioLog::table())
                    .order_by(expr!(RadioLog::unit_callsign ASC))
                    .build(&driver),
            )
            .map_ok(|row| String::decode_value(row.get_column(RadioLog::unit_callsign)))
            .map(Result::flatten)
            .try_collect()
            .await?;
        // #endregion select-projections
        assert_eq!(units, vec!["Alpha-1", "Bravo-2"]);
    }

    // Dynamic WHERE + ORDER BY built at runtime.
    #[cfg(not(feature = "disable-ordering"))]
    {
        // #region select-dynamic
        macro_rules! and {
            ($lhs:expr, $($rhs:tt)+) => {{
                let rhs = expr!($($rhs)+);
                Some(match $lhs {
                    Some(lhs) => Box::new(BinaryOp {
                        op: BinaryOpType::And,
                        lhs,
                        rhs,
                    }) as Box<dyn Expression>,
                    None => Box::new(rhs),
                })
            }};
        }

        let required_unit = Some("Alpha-1");
        let min_strength = Some(-50_i8);
        let page_size = Some(2_u32);
        let page_offset = Some(1_u32);

        let mut filter = None;
        if let Some(unit) = required_unit {
            filter = and!(filter, RadioLog::unit_callsign == #unit);
        }
        if let Some(floor) = min_strength {
            filter = and!(filter, RadioLog::signal_strength >= #floor);
        }
        let filter = filter.unwrap_or_else(|| Box::new(true));

        let page: Vec<RadioLog> = executor
            .fetch(
                Sql()
                    .select(RadioLog::columns())
                    .from(RadioLog::table())
                    .where_expr(filter)
                    .order_by([Ordered {
                        expression: RadioLog::signal_strength,
                        order: Order::DESC,
                    }])
                    .limit(page_size)
                    .offset(page_offset)
                    .build(&driver),
            )
            .and_then(|row| async { RadioLog::from_row(row) })
            .try_collect()
            .await?;
        // #endregion select-dynamic
        assert_eq!(page.len(), 2);
        assert!(page[0].signal_strength >= page[1].signal_strength);
    }

    // UPDATE.
    #[cfg(not(feature = "disable-updates"))]
    {
        // #region update
        let affected = executor
            .execute(
                Sql()
                    .update(RadioLog::table())
                    .set(expr!(
                        RadioLog::signal_strength = RadioLog::signal_strength + 5,
                        RadioLog::message = "Signal boosted",
                    ))
                    .where_expr(expr!(RadioLog::unit_callsign == "Bravo-2"))
                    .build(&driver),
            )
            .await?;
        // #endregion update
        if let Some(count) = affected.rows_affected {
            assert_eq!(count, 2);
        }
        let boosted: Vec<RadioLog> =
            RadioLog::find_many(executor, expr!(RadioLog::unit_callsign == "Bravo-2"), None)
                .try_collect()
                .await?;
        assert!(boosted.iter().all(|l| l.message == "Signal boosted"));
    }

    // DELETE.
    // #region delete
    executor
        .execute(
            Sql()
                .delete_from(RadioLog::table())
                .where_expr(expr!(RadioLog::signal_strength < -50))
                .build(&driver),
        )
        .await?;
    // #endregion delete

    let remaining: Vec<RadioLog> = RadioLog::find_many(executor, true, None)
        .try_collect()
        .await?;
    assert!(remaining.iter().all(|l| l.signal_strength >= -50));

    // BoxQueryBuilder: driver-agnostic queries stored and executed later.
    // #region boxed
    let setup: Vec<BoxQueryBuilder> = vec![
        Sql().drop_table(Crew::table()).if_exists().boxed(),
        Sql().create_table(Crew::table()).if_not_exists().boxed(),
        Sql()
            .insert_into(Crew::table())
            .values([
                Crew {
                    id: 1,
                    name: "Alpha".into(),
                    rank: 1,
                },
                Crew {
                    id: 2,
                    name: "Bravo".into(),
                    rank: 2,
                },
            ])
            .boxed(),
    ];
    for query in &setup {
        executor.execute(query).await?;
    }

    let fetch_all = Sql().select(Crew::columns()).from(Crew::table()).boxed();
    let roster: Vec<Crew> = executor
        .fetch(&fetch_all)
        .and_then(|row| async { Crew::from_row(row) })
        .try_collect()
        .await?;
    // #endregion boxed
    assert_eq!(roster.len(), 2);

    // Multi-statement batching with `.write_into(...)`.
    #[cfg(not(feature = "disable-multiple-statements"))]
    {
        // #region batch
        let writer = driver.sql_writer();
        let mut batch = AnyQuery::default();
        Sql()
            .delete_from(Crew::table())
            .where_expr(expr!(Crew::id == 1))
            .write_into(&writer, &mut batch);
        Sql()
            .select(Crew::columns())
            .from(Crew::table())
            .write_into(&writer, &mut batch);

        let results: Vec<_> = executor.run(batch).try_collect().await?;
        // #endregion batch
        let rows = results
            .iter()
            .filter(|r| matches!(r, QueryResult::Row(_)))
            .count();
        assert_eq!(rows, 1);
    }

    // Cleanup.
    silent_logs! {
        executor
            .execute(Sql().drop_table(Crew::table()).if_exists().build(&driver))
            .await?;
        RadioLog::drop_table(executor, true, false).await?;
        Operator::drop_table(executor, true, false).await?;
    }

    Ok(())
}
