use crate::silent_logs;
use serde_json::{Value as Json, json};
use tank::{Entity, Executor, Result, expr};
#[cfg(not(feature = "disable-json-access"))]
use {
    futures::stream::TryStreamExt,
    std::collections::{BTreeSet, HashMap},
    tank::{AsValue, Row, Sql},
};

#[derive(Entity, Debug, PartialEq)]
struct Record {
    #[tank(primary_key)]
    id: i32,
    document: Json,
    bytes: Box<[u8]>,
}

#[cfg(not(feature = "disable-json-access"))]
#[allow(dead_code)]
#[derive(Entity)]
struct Shipment {
    #[tank(primary_key)]
    id: i32,
    tags: Vec<String>,
    settings: HashMap<String, String>,
    profile: String,
}

pub async fn structured_data(executor: &mut impl Executor) -> Result<()> {
    silent_logs! {
        Record::drop_table(executor, true, false).await?;
    }
    Record::create_table(executor, true, true).await?;

    let first = Record {
        id: 1,
        document: json!({
            "name": "tank",
            "nested": {
                "label": "core",
                "numbers": [10, 20, 30],
                "active": true
            },
            "null_val": null,
            "a.b": "dotted",
            "$id": "dollar"
        }),
        bytes: [0x00, 0xFF, 0xDE, 0xAD, 0xBE, 0xEF, 0x80, 0x7F].into(),
    };
    first.save(executor).await?;
    let found = Record::find_one(executor, expr!(Record::id == 1)).await?;
    assert_eq!(
        found,
        Some(first),
        "JSON or binary round-trip changed the payload"
    );

    let batch_record = Record {
        id: 3,
        document: json!({"batch": true, "items": [1, "two", null]}),
        bytes: [0x10, 0x20, 0x30].into(),
    };
    Record::insert_many(executor, [&batch_record]).await?;
    let found_batch = Record::find_one(executor, expr!(Record::id == 3)).await?;
    assert_eq!(
        found_batch,
        Some(batch_record),
        "insert_many JSON or binary round-trip changed the payload"
    );
    Record::delete_many(executor, expr!(Record::id == 3)).await?;

    #[cfg(not(feature = "disable-json-access"))]
    {
        let second = Record {
            id: 2,
            document: json!({
                "name": "alpha",
                "nested": {
                    "label": "extra",
                    "numbers": [5, 15, 25],
                    "active": false
                },
                "a.b": "other",
                "$id": "two"
            }),
            bytes: [0x01, 0x02].into(),
        };
        second.save(executor).await?;

        // Top-level scalar extraction in WHERE
        let by_name =
            Record::find_many(executor, expr!(Record::document ->> "name" == "tank"), None)
                .map_ok(|v| v.id)
                .try_collect::<Vec<_>>()
                .await?;
        assert_eq!(by_name, [1]);

        // Nested key extraction
        let by_nested = Record::find_many(
            executor,
            expr!(Record::document -> "nested" ->> "label" == "extra"),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(by_nested, [2]);

        // Nested array index + CAST numeric comparison
        let by_num = Record::find_many(
            executor,
            expr!(CAST(Record::document -> "nested" -> "numbers" ->> 1 as i32) > 18),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(by_num, [1]);

        // Boolean extraction via CAST
        let by_bool = Record::find_many(
            executor,
            expr!(CAST(Record::document -> "nested" ->> "active" as bool) == true),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(by_bool, [1]);

        // LIKE on extracted text
        let by_like = Record::find_many(
            executor,
            expr!(Record::document ->> "name" == "ta%" as LIKE),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(by_like, [1]);

        // Special characters in keys (dot and leading `$`)
        let by_dotted = Record::find_many(
            executor,
            expr!(Record::document ->> "a.b" == "dotted"),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(by_dotted, [1]);

        let by_dollar = Record::find_many(
            executor,
            expr!(Record::document ->> "$id" == "dollar"),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(by_dollar, [1]);

        // Runtime `#var` key and value
        let key = "name";
        let target = "alpha";
        let by_var = Record::find_many(executor, expr!(Record::document ->> #key == #target), None)
            .map_ok(|v| v.id)
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(by_var, [2]);

        // NULL semantics: `->>` maps both missing and JSON `null` to SQL NULL
        let text_null = Record::find_many(
            executor,
            expr!(Record::document ->> "null_val" == NULL),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<BTreeSet<_>>()
        .await?;
        assert_eq!(text_null, BTreeSet::from([1, 2]));

        let text_missing = Record::find_many(
            executor,
            expr!(Record::document ->> "missing" == NULL),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<BTreeSet<_>>()
        .await?;
        assert_eq!(text_missing, BTreeSet::from([1, 2]));

        // Key existence: `->` distinguishes JSON `null` (present) from missing key (NULL)
        let key_present = Record::find_many(
            executor,
            expr!(Record::document -> "null_val" != NULL),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(key_present, [1]);

        let key_absent = Record::find_many(
            executor,
            expr!(Record::document -> "null_val" == NULL),
            None,
        )
        .map_ok(|v| v.id)
        .try_collect::<Vec<_>>()
        .await?;
        assert_eq!(key_absent, [2]);

        // #region structured-data-access
        // JSON extraction (keys, nested objects, 0-based array indices, typed CAST)
        let query = Sql()
            .select(expr!(
                Record::id,
                Record::document ->> "name" as name,
                CAST(Record::document -> "nested" -> "numbers" ->> 0 as i32) as first_num,
                Record::document -> "nested" as nested
            ))
            .from(Record::table())
            .where_expr(expr!(Record::document -> "nested" ->> "active" != NULL))
            .order_by(expr!(Record::document ->> "name" ASC))
            .build(&executor.driver());

        // Array/list indexing (0-based), map lookup, and struct field access
        let _structured = Sql()
            .select(expr!(
                Shipment::tags[0] as first_tag,
                Shipment::settings["theme"] as theme,
                Shipment::profile.age as age
            ))
            .from(Shipment::table())
            .where_expr(expr!(
                Shipment::tags[0] == "urgent"
                    && Shipment::settings["theme"] == "dark"
                    && Shipment::profile.age >= 30
            ));
        // #endregion structured-data-access

        let rows = executor
            .fetch(query)
            .and_then(|row| async move {
                Ok((
                    i32::decode_value(row.get_column("id").unwrap())?,
                    String::decode_value(row.get_column("name").unwrap())?,
                    i32::decode_value(row.get_column("first_num").unwrap())?,
                    Json::decode_value(row.get_column("nested").unwrap())?,
                ))
            })
            .try_collect::<Vec<_>>()
            .await?;
        assert_eq!(
            rows,
            [
                (
                    2,
                    "alpha".to_string(),
                    5,
                    json!({ "label": "extra", "numbers": [5, 15, 25], "active": false }),
                ),
                (
                    1,
                    "tank".to_string(),
                    10,
                    json!({ "label": "core", "numbers": [10, 20, 30], "active": true }),
                ),
            ]
        );

        #[cfg(not(feature = "disable-indexing"))]
        {
            #[derive(Entity, Debug, PartialEq)]
            struct TaggedItem {
                #[tank(primary_key)]
                id: i32,
                tags: [String; 3],
            }

            silent_logs! {
                TaggedItem::drop_table(executor, true, false).await?;
            }
            TaggedItem::create_table(executor, true, true).await?;

            TaggedItem::insert_many(
                executor,
                &[
                    TaggedItem {
                        id: 1,
                        tags: ["urgent".into(), "backend".into(), "rust".into()],
                    },
                    TaggedItem {
                        id: 2,
                        tags: ["normal".into(), "frontend".into(), "docs".into()],
                    },
                ],
            )
            .await?;

            // 0-based array indexing in WHERE (static literal and `#var`)
            let by_first =
                TaggedItem::find_many(executor, expr!(TaggedItem::tags[0] == "urgent"), None)
                    .map_ok(|v| v.id)
                    .try_collect::<Vec<_>>()
                    .await?;
            assert_eq!(by_first, [1]);

            let idx = 2_i32;
            let by_var_idx =
                TaggedItem::find_many(executor, expr!(TaggedItem::tags[#idx] == "docs"), None)
                    .map_ok(|v| v.id)
                    .try_collect::<Vec<_>>()
                    .await?;
            assert_eq!(by_var_idx, [2]);

            // 0-based array indexing with a prepared `?` parameter
            let mut prepared =
                TaggedItem::prepare_find(executor, expr!(TaggedItem::tags[?] == "backend"), None)
                    .await?;
            prepared.bind(1_i32)?;
            let by_param = executor
                .fetch(&mut prepared)
                .and_then(|row| async { Ok(TaggedItem::from_row(row)?.id) })
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(by_param, [1]);

            // 0-based array indexing in SELECT projections
            let query = Sql()
                .select(expr!(
                    TaggedItem::id,
                    TaggedItem::tags[0] as first_tag,
                    TaggedItem::tags[1] as second_tag
                ))
                .from(TaggedItem::table())
                .order_by(expr!(TaggedItem::id ASC))
                .build(&executor.driver());
            let projected = executor
                .fetch(query)
                .and_then(|row| async move {
                    Ok((
                        i32::decode_value(row.get_column("id").unwrap())?,
                        String::decode_value(row.get_column("first_tag").unwrap())?,
                        String::decode_value(row.get_column("second_tag").unwrap())?,
                    ))
                })
                .try_collect::<Vec<_>>()
                .await?;
            assert_eq!(
                projected,
                [
                    (1, "urgent".to_string(), "backend".to_string()),
                    (2, "normal".to_string(), "frontend".to_string()),
                ]
            );
        }
    }

    Ok(())
}
