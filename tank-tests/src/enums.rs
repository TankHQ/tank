#![allow(unused_imports)]
use crate::silent_logs;
use anyhow::anyhow;
use futures::stream::{StreamExt, TryStreamExt};
use rust_decimal::{Decimal, prelude::FromPrimitive};
use std::{
    borrow::Cow,
    cell::{Cell, RefCell},
    ops::Deref,
    pin::pin,
    sync::{Arc, LazyLock},
};
use tank::{
    AnyQuery, AsValue, Driver, Entity, Error, Executor, FixedDecimal, Query, QueryResult, RawQuery,
    Result, RowsAffected, Sql, SqlWriter, Value, ValueOwned, expr,
};
use time::{Date, Time, macros::date};
use tokio::sync::Mutex;
use uuid::Uuid;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum SomeEnum {
    FirstValue,
    SecondValue,
}
impl AsValue for SomeEnum {
    fn as_empty_value() -> ValueOwned {
        Value::Varchar(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        match self {
            Self::FirstValue => Value::Varchar(Some("first".into())),
            Self::SecondValue => Value::Varchar(Some("second".into())),
        }
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        if let Value::Varchar(Some(v), ..) = value.as_value().try_as(&Value::Varchar(None))? {
            match v.deref() {
                "first" => return Ok(Self::FirstValue),
                "second" => return Ok(Self::SecondValue),
                _ => {}
            }
        }
        Err(anyhow!("Could not decode SomeEnum from value"))
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum AnotherEnum {
    Alpha,
    Bravo,
    Charlie,
    Delta,
}
impl AsValue for AnotherEnum {
    fn as_empty_value() -> ValueOwned {
        Value::Int8(None)
    }
    fn as_value<'a>(self) -> Value<'a>
    where
        Self: 'a,
    {
        match self {
            Self::Alpha => Value::Int8(Some(0)),
            Self::Bravo => Value::Int8(Some(1)),
            Self::Charlie => Value::Int8(Some(2)),
            Self::Delta => Value::Int8(Some(3)),
        }
    }
    fn decode_value(value: impl AsValue) -> Result<Self>
    where
        Self: Sized,
    {
        if let Value::Int8(Some(v), ..) = value.as_value().try_as(&Value::Int8(None))? {
            match v {
                0 => return Ok(Self::Alpha),
                1 => return Ok(Self::Bravo),
                2 => return Ok(Self::Charlie),
                3 => return Ok(Self::Delta),
                _ => {}
            }
        }
        Err(anyhow!("Could not decode AnotherEnum from value"))
    }
}

#[derive(Entity, PartialEq, Debug)]
#[tank(primary_key = (id, another_enum))]
struct Entry {
    id: i32,
    some_enum: Option<SomeEnum>,
    #[tank(clustering_key)]
    another_enum: AnotherEnum,
}

pub async fn enums(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    // Setup
    silent_logs! {
        Entry::drop_table(executor, true, false).await?;
    }
    Entry::create_table(executor, true, true).await?;

    // Operations
    let mut entry = Entry {
        id: 1,
        some_enum: Some(SomeEnum::FirstValue),
        another_enum: AnotherEnum::Delta,
    };
    entry.save(executor).await?;
    let value = Entry::find_one(executor, true).await?;
    assert_eq!(
        value,
        Some(Entry {
            id: 1,
            some_enum: Some(SomeEnum::FirstValue),
            another_enum: AnotherEnum::Delta,
        })
    );

    entry.some_enum = None;
    entry.save(executor).await?;
    Entry::insert_many(
        executor,
        &[
            Entry {
                id: 1,
                some_enum: Some(SomeEnum::SecondValue),
                another_enum: AnotherEnum::Charlie,
            },
            Entry {
                id: 1,
                some_enum: None,
                another_enum: AnotherEnum::Bravo,
            },
        ],
    )
    .await?;
    let entries = executor
        .fetch(
            Sql()
                .select(expr!(*))
                .from(Entry::table())
                .where_expr(expr!(id == 1))
                .order_by(expr!(Entry::another_enum ASC))
                .build(&executor.driver()),
        )
        .map_ok(Entry::from_row)
        .map(Result::flatten)
        .try_collect::<Vec<_>>()
        .await?;
    assert_eq!(
        entries,
        [
            Entry {
                id: 1,
                some_enum: None,
                another_enum: AnotherEnum::Bravo,
            },
            Entry {
                id: 1,
                some_enum: Some(SomeEnum::SecondValue),
                another_enum: AnotherEnum::Charlie,
            },
            Entry {
                id: 1,
                some_enum: None,
                another_enum: AnotherEnum::Delta,
            },
        ]
    );

    Ok(())
}
