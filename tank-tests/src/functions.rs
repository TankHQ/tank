use crate::silent_logs;
use std::sync::LazyLock;
#[cfg(not(feature = "disable-log10"))]
use tank::expr;
use tank::{Entity, Executor, Result, Sql, cols, stream::TryStreamExt};
use tokio::sync::Mutex;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Entity, Debug, PartialEq)]
#[tank(name = "fn_items")]
pub struct FnItem {
    #[tank(primary_key)]
    pub id: i32,
    pub label: String,
    pub note: Option<String>,
    pub padded: String,
    pub score: i32,
    pub ratio: f64,
}

#[derive(Entity, Debug, PartialEq)]
struct FnResult {
    id: i32,
    note: String,
    filtered_label: Option<String>,
    lower_label: String,
    upper_label: String,
    label_len: i64,
    trimmed: String,
    ltrimmed: String,
    rtrimmed: String,
    joined: String,
    replaced: String,
    abs_score: i32,
    rounded: f64,
}

#[cfg(not(feature = "disable-log10"))]
#[derive(Entity, Debug, PartialEq)]
struct MathResult {
    c: f64,
    f: f64,
    s: f64,
    p: f64,
    l: f64,
    a: f64,
}

pub async fn functions(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    silent_logs! {
        FnItem::drop_table(executor, true, false).await?;
    }
    FnItem::create_table(executor, true, false).await?;
    FnItem::insert_many(
        executor,
        &[
            FnItem {
                id: 1,
                label: "FooBar".into(),
                note: None,
                padded: "  hello  ".into(),
                score: -42,
                ratio: 2.6,
            },
            FnItem {
                id: 2,
                label: "none".into(),
                note: Some("present".into()),
                padded: "  world  ".into(),
                score: 7,
                ratio: 3.2,
            },
        ],
    )
    .await?;

    // Null handling, string, and basic math functions
    let mut rows = executor
        .fetch(
            Sql()
                .select(cols!(
                    FnItem::id,
                    COALESCE(FnItem::note, "fallback") as note,
                    NULLIF(FnItem::label, "none") as filtered_label,
                    LOWER(FnItem::label) as lower_label,
                    UPPER(FnItem::label) as upper_label,
                    LENGTH(FnItem::label) as label_len,
                    TRIM(FnItem::padded) as trimmed,
                    LTRIM(FnItem::padded) as ltrimmed,
                    RTRIM(FnItem::padded) as rtrimmed,
                    CONCAT(FnItem::label, "-", "ok") as joined,
                    REPLACE(FnItem::label, "Foo", "Baz") as replaced,
                    ABS(FnItem::score) as abs_score,
                    ROUND(FnItem::ratio) as rounded
                ))
                .from(FnItem::table())
                .build(&executor.driver()),
        )
        .and_then(|row| async move { FnResult::from_row(row) })
        .try_collect::<Vec<_>>()
        .await?;
    rows.sort_by_key(|r| r.id);

    assert_eq!(
        rows,
        [
            FnResult {
                id: 1,
                note: "fallback".into(),
                filtered_label: Some("FooBar".into()),
                lower_label: "foobar".into(),
                upper_label: "FOOBAR".into(),
                label_len: 6,
                trimmed: "hello".into(),
                ltrimmed: "hello  ".into(),
                rtrimmed: "  hello".into(),
                joined: "FooBar-ok".into(),
                replaced: "BazBar".into(),
                abs_score: 42,
                rounded: 3.0,
            },
            FnResult {
                id: 2,
                note: "present".into(),
                filtered_label: None,
                lower_label: "none".into(),
                upper_label: "NONE".into(),
                label_len: 4,
                trimmed: "world".into(),
                ltrimmed: "world  ".into(),
                rtrimmed: "  world".into(),
                joined: "none-ok".into(),
                replaced: "none".into(),
                abs_score: 7,
                rounded: 3.0,
            },
        ]
    );

    // Math functions that require SQLite's optional math extension
    #[cfg(not(feature = "disable-log10"))]
    {
        let rows = executor
            .fetch(
                Sql()
                    .select(cols!(
                        CEIL(FnItem::ratio) as c,
                        FLOOR(FnItem::ratio) as f,
                        SQRT(16.0) as s,
                        POW(2.0, 5.0) as p,
                        ROUND(LOG(EXP(3.0))) as l,
                        ROUND(ATAN2(0.0, 1.0)) as a
                    ))
                    .from(FnItem::table())
                    .where_expr(expr!(FnItem::id == 1))
                    .build(&executor.driver()),
            )
            .and_then(|row| async move { MathResult::from_row(row) })
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            rows,
            [MathResult {
                c: 3.0,
                f: 2.0,
                s: 4.0,
                p: 32.0,
                l: 3.0,
                a: 0.0,
            }]
        );
    }

    Ok(())
}
