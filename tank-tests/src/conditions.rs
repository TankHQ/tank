use crate::silent_logs;
use futures::stream::StreamExt;
use std::sync::LazyLock;
use tank::{Entity, Executor, Result, Sql, expr};
use tokio::sync::Mutex;

static MUTEX: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

#[derive(Entity, Debug, PartialEq)]
#[tank(schema = "testing", name = "conditions")]
struct ConditionEntry {
    #[tank(primary_key)]
    id: i32,
    name: Option<String>,
    active: bool,
    verified: Option<bool>,
}

pub async fn conditions(executor: &mut impl Executor) -> Result<()> {
    let _lock = MUTEX.lock().await;

    // Setup
    silent_logs! {
        ConditionEntry::drop_table(executor, true, false).await?;
    }
    ConditionEntry::create_table(executor, true, true).await?;

    // Operations
    let entries = vec![
        ConditionEntry {
            id: 1,
            name: Some("Alice".into()),
            active: true,
            verified: Some(true),
        },
        ConditionEntry {
            id: 2,
            name: Some("Bob".into()),
            active: false,
            verified: Some(false),
        },
        ConditionEntry {
            id: 3,
            name: None,
            active: true,
            verified: None,
        },
        ConditionEntry {
            id: 4,
            name: Some("Charlie".into()),
            active: true,
            verified: Some(true),
        },
    ];
    ConditionEntry::insert_many(executor, &entries).await?;

    let count = ConditionEntry::find_many(executor, expr!(name != NULL), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 3, "Should find 3 entries where `name IS NOT NULL`");

    let count = ConditionEntry::find_many(executor, expr!(name == NULL), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 1, "Should find 1 entry where `name IS NULL`");

    let count = ConditionEntry::find_many(executor, expr!(id == (1, 3, 5) as IN), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 2, "Should find 2 entries with `id IN (1, 3, 5)`");

    let ids = [1, 3, 5];
    let count = ConditionEntry::find_many(executor, expr!(id == #ids as IN), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(
        count, 2,
        "Should find 2 entries with `id IN (1, 3, 5)` from a Rust array"
    );

    let names = vec!["Alice", "Bob"];
    let count = ConditionEntry::find_many(
        executor,
        expr!(ConditionEntry::name == #names as IN && ConditionEntry::name != NULL),
        None,
    )
    .map(Result::unwrap)
    .count()
    .await;
    assert_eq!(
        count, 2,
        "Should find 2 entries with `name IN ('Alice', 'Bob')` from a Rust Vec"
    );

    let count = ConditionEntry::find_many(executor, expr!(!active), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 1, "Should find 1 inactive entry");

    let count = ConditionEntry::find_many(executor, expr!(id > 3 && active == true), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 1, "Should find 1 entry with `id > 3` and active");

    let count =
        ConditionEntry::find_many(executor, expr!(ConditionEntry::name == "%e" as LIKE), None)
            .map(Result::unwrap)
            .count()
            .await;
    assert_eq!(count, 2, "Should find 2 entry with `name LIKE '%e'`");

    let count =
        ConditionEntry::find_many(executor, expr!(ConditionEntry::name != "%e" as LIKE), None)
            .map(Result::unwrap)
            .count()
            .await;
    assert_eq!(count, 1, "Should find 1 entry with `name NOT LIKE '%e'`");

    let count = ConditionEntry::find_many(
        executor,
        expr!(ConditionEntry::name != "Alice" && ConditionEntry::name != NULL),
        None,
    )
    .map(Result::unwrap)
    .count()
    .await;
    assert_eq!(count, 2, "Should find 2 entries with `name != 'Alice'`");

    let count = ConditionEntry::find_many(
        executor,
        expr!(ConditionEntry::name != ("Alice", "Bob") as IN && ConditionEntry::name != NULL),
        None,
    )
    .map(Result::unwrap)
    .count()
    .await;
    assert_eq!(
        count, 1,
        "Should find 1 entry with `name NOT IN ('Alice', 'Bob')`"
    );

    #[cfg(not(feature = "disable-glob"))]
    {
        let count =
            ConditionEntry::find_many(executor, expr!(ConditionEntry::name == "A*" as GLOB), None)
                .map(Result::unwrap)
                .count()
                .await;
        assert_eq!(count, 1, "Should find 1 entry with `name GLOB 'A*'`");

        let count = ConditionEntry::find_many(
            executor,
            expr!(ConditionEntry::name != "?li*" as GLOB),
            None,
        )
        .map(Result::unwrap)
        .count()
        .await;
        assert_eq!(
            count, 2,
            "Should find 2 entries with name not matching GLOB '?li*'"
        );
    }

    let count = ConditionEntry::find_many(executor, expr!(!(ConditionEntry::name > "Bob")), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 2, "Should find 2 entries with `NOT (name > 'Bob')`");

    let count = ConditionEntry::find_many(executor, expr!(!ConditionEntry::verified), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 1, "Should find 1 entry with `NOT verified`");

    let count = ConditionEntry::find_many(executor, expr!(!(ConditionEntry::id + 1 == 3)), None)
        .map(Result::unwrap)
        .count()
        .await;
    assert_eq!(count, 3, "Should find 3 entries with `NOT (id + 1 = 3)`");

    let negative_id = -2_i32;
    let count = ConditionEntry::find_many(
        executor,
        expr!(ConditionEntry::id == -#negative_id && ConditionEntry::active == false),
        None,
    )
    .map(Result::unwrap)
    .count()
    .await;
    assert_eq!(
        count, 1,
        "Should find 1 entry with `id = -(-2) AND active = false`"
    );

    let insert = Sql()
        .insert_into(ConditionEntry::table())
        .columns([
            ConditionEntry::id,
            ConditionEntry::name,
            ConditionEntry::active,
            ConditionEntry::verified,
        ])
        .values([expr!(5, "line1\nline2", true, NULL)])
        .build(&executor.driver());
    executor.execute(insert).await?;

    let by_like = ConditionEntry::find_one(
        executor,
        expr!(ConditionEntry::name == "line1%line2" as LIKE),
    )
    .await?;
    assert_eq!(by_like.map(|entry| entry.id), Some(5));

    #[cfg(not(feature = "disable-glob"))]
    {
        let by_glob = ConditionEntry::find_one(
            executor,
            expr!(ConditionEntry::name == "line1*line2" as GLOB),
        )
        .await?;
        assert_eq!(by_glob.map(|entry| entry.id), Some(5));
    }
    Ok(())
}
