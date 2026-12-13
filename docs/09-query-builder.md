# Query Builder
###### *Field Manual Section 9* - Fire Control

Entity helpers cover standard maneuvers, but real campaigns demand custom firing solutions: filtered projections, grouped reports, conditional updates, server-side copies, standalone tables, and driver-agnostic query pipelines. Call [`tank::Sql()`](https://docs.rs/tank/latest/tank/struct.Sql.html) to assemble any statement with compile-time clause discipline and render it into the target backend's native SQL-like dialect (or specific types in case of Mongo and others).

## Arsenal Overview

Every statement starts from `Sql()` and advances through a typed builder that enforces valid clause order at compile time:

| Entry Point                  | Statement                                     |
| ---------------------------- | --------------------------------------------- |
| `Sql().select(columns)`      | `SELECT [DISTINCT] ...`                       |
| `Sql().insert_into(table)`   | `INSERT INTO ... VALUES / SELECT` and upserts |
| `Sql().update(dataset)`      | `UPDATE ... SET ... WHERE ...`                |
| `Sql().delete_from(dataset)` | `DELETE FROM ... WHERE ...`                   |
| `Sql().create_table(table)`  | `CREATE TABLE [IF NOT EXISTS] ...`            |
| `Sql().drop_table(table)`    | `DROP TABLE [IF EXISTS] ...`                  |
| `Sql().create_schema(name)`  | `CREATE SCHEMA [IF NOT EXISTS] ...`           |
| `Sql().drop_schema(name)`    | `DROP SCHEMA [IF EXISTS] ...`                 |

The examples below reuse the `Operator` and `RadioLog` entities from [Section 7](07-simple-operations.md#operations-schema).

## Finishing a Builder

Every complete builder ends in one of three ways:

- `.build(&driver)`: Renders a driver-specific [`Query<D>`](https://docs.rs/tank/latest/tank/enum.Query.html) ready for `executor.run`, `executor.fetch`, or `executor.execute`. Borrows `&self`, so the same builder can be rendered more than once (even for different drivers).
- `.write_into(&driver.sql_writer(), &mut out)`: Appends the statement into an existing [`AnyQuery`](https://docs.rs/tank/latest/tank/enum.AnyQuery.html) for multi-statement batches (think about `AnyQuery` as a type-erased version of `Query<D>` that does not depend on the driver at a type level only, the query inside is still driver-specific).
- `.boxed()`: Erases the concrete builder and driver into a [`BoxQueryBuilder`](https://docs.rs/tank/latest/tank/struct.BoxQueryBuilder.html). Store it in a struct, slice, or `Vec`, then pass `&query` (reusable) or `query` (one-shot) directly to any executor. The executor's driver renders it before sending to the database.

> [!NOTE]
> `.boxed()` requires `Self: 'static`. Owned values, `Entity::table()`, `Entity::columns()`, single-item `expr!(...)`, and lazy iterators over owned data all satisfy `'static`. Multi-item `expr!(a, b)` borrows stack temporaries, so use `[expr!(a), expr!(b)]` or arrays of `ColumnRef` when boxing a query.

## Naming Targets

Builders that take a table (`from`, `insert_into`, `update`, `delete_from`, `create_table`, `drop_table`) accept any target convertible to [`TableRef`](https://docs.rs/tank/latest/tank/struct.TableRef.html), and `select().from(...)` accepts any [`Dataset`](https://docs.rs/tank/latest/tank/trait.Dataset.html):

- **Entity table**: `Operator::table()` (carries schema, columns, primary key, and unique metadata).
- **Bare table name**: `"radio_log"` or an owned `String`.
- **Schema and table pair**: `("operations", "radio_log")`, or dynamic pairs like `("operations", format!("radio_log_{year}"))`.
- **Customized `TableRef`**: clone `RadioLog::table().clone()`, change `.name`, or call `.with_alias("r".into())`.
- **Entity reference**: `&operator` resolves to `Operator::table()`.
- **Join tree** (for `from`): `join!(Operator JOIN RadioLog ON Operator::id == RadioLog::operator)`.

## Select

`Sql().select(columns)` walks through the SQL clauses in strict order:

`select` -> `distinct` -> `from` -> `where_expr` -> `group_by` -> `having` -> `order_by` -> `limit` -> `offset`

Every clause after `select` is optional, may be skipped, and can be called at most once:

- `.distinct()`: Emits `SELECT DISTINCT` (called right after `select`).
- `.offset(Option<u32>)`: Skips leading rows, with or without `.limit(...)`. Drivers that require a limit alongside an offset (SQLite, MySQL) emit unbounded limit when not specified.

<<< @/../tank-tests/src/query_builder.rs#select-clauses [Rust]

### Projections and Single Columns

`select`, `group_by`, and `order_by` accept any [`ExpressionCollection`](https://docs.rs/tank/latest/tank/trait.ExpressionCollection.html), so pick the form that fits the mission:

- **All entity columns**: `Operator::columns()`
- **Typed column array**: `[Operator::callsign, Operator::service_rank]`
- **Single column without brackets**: `RadioLog::unit_callsign`
- **Filtered column iterator**: `Operator::columns().iter().filter(|c| c.name() != "enlistment_date")`
- **Expressions, aggregates, and aliases**: `expr!(RadioLog::signal_strength as rssi, COUNT(*) as total)`
- **Wildcard**: `expr!(*)`, `expr!()`, or `tank::NA`
- **Scalar query without `FROM`**: `Sql().select(expr!(1 + 1, CURRENT_TIMESTAMP())).build(&driver)`

<<< @/../tank-tests/src/query_builder.rs#select-projections [Rust]

### Dynamic Filters and Ordering

When filter parameters or sort directions are only known at runtime, a small local macro can build a `BinaryOp` tree of `Box<dyn Expression>` clauses cleanly, and [`Ordered`](https://docs.rs/tank/latest/tank/struct.Ordered.html) values can be passed directly to `order_by`. Falling back to `Box::new(true)` when no filter is active omits the `WHERE` clause cleanly across SQL and NoSQL backends, while `limit(Option<u32>)` and `offset(Option<u32>)` take optional page parameters natively:

<<< @/../tank-tests/src/query_builder.rs#select-dynamic [Rust]

> [!TIP]
> For joins with `Sql().select(...).from(join!(...))`, see [Section 8 - Selecting & Ordering](08-advanced-operations.md#selecting-ordering). For prepared `SELECT` statements with `?` placeholders, see [Section 10 - Prepared Statements](10-raw-sql.md#prepared-statements).

## Insert

`Sql().insert_into(table)` supports three distinct payload modes: typed entities, explicit columns with rows of values or expressions, and `INSERT ... SELECT`.

### Inserting Entities

`.values(entities)` accepts any cloneable iterator yielding [`AsEntity`](https://docs.rs/tank/latest/tank/trait.AsEntity.html) items (either references `&E` or owned values `E`). The iterator is evaluated lazily when `.build(...)` or `.write_into(...)` runs:

- **Borrowed slices or arrays** (`&operators`, `[&steel, &viper]`): Zero-copy borrowing from each entity, works even when the struct does not derive `Clone`.
- **Owned arrays or vectors** (`[crew_a, crew_b]`, `vec![...]`): Moves fields into values without cloning strings or vectors, and satisfies `'static` for `.boxed()` (requires `Clone` on the entity).
- **Filtered iterators** (`logs.iter().filter(|l| l.signal_strength > -80)`): Drops unwanted rows inline without allocating an intermediate `Vec`.
- **Mapped iterators** (`(1..=3).map(|seq| RadioLog { ... })`): Synthesizes owned entities on the fly, works even without `Clone` on the entity, and can be `.boxed()`.

<<< @/../tank-tests/src/query_builder.rs#insert-entities [Rust]

When the target table is named by hand (for example `Sql().insert_into(("operations", "radio_log_archive")).values(&logs)`), Tank automatically copies the entity's column list and primary key onto the target so both column names and `.update()` upserts work without extra wiring.

### Upserts with `.update()`

Chaining `.update()` after `.values(...)` turns the insert into an upsert keyed on the target table's primary key (`ON CONFLICT (...) DO UPDATE SET ...` on Postgres/SQLite/DuckDB, `ON DUPLICATE KEY UPDATE ...` on MySQL/MariaDB, `upsert: true` on MongoDB). This is the exact statement `entity.save(...)` builds:

<<< @/../tank-tests/src/query_builder.rs#insert-upsert [Rust]

If the target `TableRef` has no primary key, `.update()` has no conflict target and renders a plain `INSERT`.

### Explicit Columns, Values, and Placeholders

Call `.columns(...)` before `.values(...)` when inserting a subset of columns, targeting a table without an entity struct, or building a parameterized `INSERT`.

`.columns(...)` accepts typed `ColumnRef`s (honoring `#[tank(name = "...")]`), `Entity::columns()`, filtered column iterators, or string names. `.values(...)` then takes any cloneable iterator of row iterators whose cells implement `Expression`:

<<< @/../tank-tests/src/query_builder.rs#insert-explicit [Rust]

The same form handles prepared placeholders, per-cell SQL expressions, re-inserted `RowOwned` records, and runtime-width placeholder rows without allocating a placeholder `Vec`:

```rust
use std::iter;
use tank::{Operand, Row, Sql, expr};

// Prepared statement with two placeholder rows
let prepared_sql = Sql()
    .insert_into(("operations", "radio_log"))
    .columns([RadioLog::id, RadioLog::message])
    .values([expr!(?, ?), expr!(?, ?)])
    .build(&driver);

// SQL expressions inside VALUES, with upsert on the table primary key
let expr_upsert = Sql()
    .insert_into(RadioLog::table())
    .columns([RadioLog::id, RadioLog::message])
    .values([expr!(?, COALESCE(?, "no traffic"))])
    .update()
    .build(&driver);

// Runtime-width placeholder row for dynamic column lists
let column_names = ["id", "message", "unit_callsign"];
let dynamic_insert = Sql()
    .insert_into(("operations", "radio_log"))
    .columns(column_names)
    .values([iter::repeat_n(&Operand::QuestionMark, column_names.len())])
    .build(&driver);
```

When re-inserting decoded or forwarded [`Row`](https://docs.rs/tank/latest/tank/trait.Row.html) values, map them directly with `.values(rows.iter().map(Row::values))`.

### Insert from Select

`Sql().insert_into(table).select(columns)` (optionally preceded by `.columns([...])`) emits `INSERT INTO ... SELECT ...` and continues as a full `SelectQueryBuilder`. `from`, `where_expr`, `distinct`, `group_by`, `having`, `order_by`, `limit`, and `offset` all work as usual. Without `.columns(...)`, selected columns match the target table's columns by position:

<<< @/../tank-tests/src/query_builder.rs#insert-select [Rust]

> [!WARNING]
> `INSERT ... SELECT` is not supported by ScyllaDB/Cassandra or Valkey/Redis.

## Update

`Sql().update(dataset)` builds an `UPDATE` statement. Both `.set(...)` and `.where_expr(...)` are enforced by the type system before `.build()`, `.write_into()`, or `.boxed()` becomes available, preventing accidental full-table updates.

Each assignment in `.set(...)` is written with `=` (or compound: `-=`, `*=`, ..). Targets render unqualified as SQL requires. Values can be literals, `#variable` captures, `?` placeholders, or column expressions:

<<< @/../tank-tests/src/query_builder.rs#update [Rust]

For a single entity, target its row with `.where_expr(entity.primary_key_expr())`. To intentionally update every row, call `.where_expr(true)`. When boxing an update or assembling assignments dynamically, pass a single owned expression such as `.set(expr!(RadioLog::signal_strength = -40))`, an owned array, or a `&Vec<Box<dyn Expression>>`.

> [!WARNING]
> Passing `.where_expr(true)` updates **every row** in the table. Engines that require a primary key predicate (ScyllaDB/Cassandra) reject unkeyed updates.
>
> Driver limits:
> - **ClickHouse / chDB** render `ALTER TABLE ... UPDATE ... WHERE ...`.
> - **ScyllaDB / Cassandra** accept column arithmetic only on counter columns.
> - **MongoDB** and **Valkey / Redis** do not support plain `UPDATE`. Use `entity.save(...)` or `Sql().insert_into(...).values(...).update()` instead.

## Delete

`Sql().delete_from(dataset)` builds a `DELETE FROM` statement. Calling `.where_expr(...)` is enforced at compile time before finalizing the query. Pass an `expr!` predicate, `?` placeholders, `entity.primary_key_expr()`, or `.where_expr(true)` to delete every row:

<<< @/../tank-tests/src/query_builder.rs#delete [Rust]

> [!WARNING]
> Passing `.where_expr(true)` deletes **every row** in the table.

## Create Table

`Sql().create_table(table)` creates a table either from an existing `Entity::table()` or from scratch using runtime [`ColumnDef`](https://docs.rs/tank/latest/tank/struct.ColumnDef.html) definitions.

### Schema and Standalone Tables

Use `Sql().create_schema(name)` before creating tables in a new schema. `ColumnDef::from_type::<T>(name)` maps any Tank-supported Rust type `T` into the driver's column type (non-null by default), and chained builder methods attach constraints:

<<< @/../tank-tests/src/query_builder.rs#schema-create-table [Rust]

### Column Definitions (`ColumnDef`)

Every column attribute available in `#[tank(...)]` has a matching builder method on `ColumnDef`:

| Method                                     | Effect                                                                                  |
| ------------------------------------------ | --------------------------------------------------------------------------------------- |
| `ColumnDef::from_type::<T>(name)`          | Creates a `NOT NULL` column with the SQL type mapped from `T`                           |
| `.nullable(bool)`                          | Controls whether the column accepts `NULL` (default `false`)                            |
| `.primary_key()`                           | Marks the column as primary key (multiple marked columns form a composite key in order) |
| `.clustering_key()`                        | Marks a primary-key column as a clustering key for ScyllaDB/Cassandra                   |
| `.unique()`                                | Adds an inline column-level `UNIQUE` constraint                                         |
| `.default_value(val)`                      | Sets a literal default (`bool`, `i64`, `f64`, `char`, `&'static str`, `String`, `Value`)|
| `.default_expr(expr)`                      | Sets a `Send + Sync + 'static` expression as the column default                         |
| `.references(target)`                      | Foreign key target: `Entity::col`, `("table", "col")`, `("schema", "table", "col")`, or `ColumnRef` |
| `.on_delete(Action::...)`                  | Foreign key delete action: `NoAction`, `Restrict`, `Cascade`, `SetNull`, `SetDefault`   |
| `.on_update(Action::...)`                  | Foreign key update action: `NoAction`, `Restrict`, `Cascade`, `SetNull`, `SetDefault`   |
| `.type_override(driver, sql_type)`         | Overrides the emitted SQL type for one driver (chainable across drivers)                |
| `.comment(text)`                           | Sets the column comment (emitted inline on MySQL/MariaDB)                               |

Example combining referential actions, defaults, and driver overrides:

```rust
use tank::{Action, ColumnDef, Sql};
use uuid::Uuid;

let ddl = Sql()
    .create_table(("operations", "dispatch_orders"))
    .if_not_exists()
    .columns([
        ColumnDef::from_type::<Uuid>("id").primary_key(),
        ColumnDef::from_type::<Uuid>("operator_id")
            .references(Operator::id)
            .on_delete(Action::Cascade)
            .on_update(Action::Restrict),
        ColumnDef::from_type::<Uuid>("backup_operator_id")
            .nullable(true)
            .references(("operations", "radio_operator", "id"))
            .on_delete(Action::SetNull),
        ColumnDef::from_type::<i32>("priority").default_value(3_i64),
        ColumnDef::from_type::<String>("code")
            .type_override("postgres", "VARCHAR(32)")
            .type_override("mysql", "VARCHAR(32)")
            .unique()
            .comment("Short dispatch code"),
    ])
    .build(&driver);
```

### Table Constraints: `if_not_exists`, `primary_key`, and `unique`

`CreateTableQueryBuilder` enforces clause order (`create_table` -> `if_not_exists` -> `columns` -> `primary_key` -> `unique`):

- `.if_not_exists()`: Guards repeated creation (called right after `create_table`).
- `.primary_key(names)`: Sets the primary key in explicit key order and replaces any column-level `.primary_key()` marks. Accepts string names or typed `ColumnRef`s.
- `.unique(names)`: Adds a table-level `UNIQUE (...)` constraint (single or multi-column). Call it multiple times to add several unique constraints. Accepts string names or typed `ColumnRef`s.

<<< @/../tank-tests/src/query_builder.rs#create-composite [Rust]

You can also start from an entity's `TableRef` and attach extra table constraints without re-declaring its columns:

```rust
let mut staging = Operator::table().clone();
staging.name = "radio_operator_staging".into();

let query = Sql()
    .create_table(staging)
    .if_not_exists()
    .unique([Operator::callsign])
    .build(&driver);
```

> [!NOTE]
> `Sql().create_table(...)` emits a single `CREATE TABLE` statement. It does not create the schema (call `Sql().create_schema(...)` separately) or emit trailing `COMMENT ON COLUMN` statements on Postgres/DuckDB (use `Entity::create_table` or `SqlWriter::write_column_comment` for those).

## Drop Table

`Sql().drop_table(table)` drops a table by entity `TableRef`, bare name, or `(schema, table)` pair. Add `.if_exists()` to ignore missing tables:

<<< @/../tank-tests/src/query_builder.rs#drop-table [Rust]

## Create and Drop Schema

`Sql().create_schema(name)` and `Sql().drop_schema(name)` accept `&'static str`, `String`, or `Cow<'static, str>` and guard with `.if_not_exists()` or `.if_exists()`:

```rust
use tank::Sql;

executor
    .execute(Sql().drop_schema("operations").if_exists().build(&driver))
    .await?;
executor
    .execute(Sql().create_schema("operations").if_not_exists().build(&driver))
    .await?;
```

Each driver translates schema DDL to its native concept:
- **Postgres, DuckDB, MySQL, MariaDB**: `CREATE SCHEMA` / `DROP SCHEMA`
- **ClickHouse, chDB**: `CREATE DATABASE` / `DROP DATABASE`
- **ScyllaDB, Cassandra**: `CREATE KEYSPACE` / `DROP KEYSPACE`
- **MongoDB**: creates or drops the database payload
- **SQLite, Valkey**: no-op (SQLite prefixes schema names directly onto the table identifier)

## Driver-Agnostic Queries with `BoxQueryBuilder`

Call `.boxed()` on any builder to store heterogeneous statements without fixing the driver up front. Each [`BoxQueryBuilder`](https://docs.rs/tank/latest/tank/struct.BoxQueryBuilder.html) can be executed against any backend that supports the operation:

<<< @/../tank-tests/src/query_builder.rs#boxed [Rust]

Use `query.build(&driver)` or `query.build_into(&driver, &mut out)` when you want to inspect the rendered SQL before firing.

## Multi-Statement Batches with `write_into`

On drivers that accept multiple statements per roundtrip, call `.write_into(&writer, &mut query)` on consecutive builders to pack them into a single [`AnyQuery`](https://docs.rs/tank/latest/tank/enum.AnyQuery.html), then stream mixed `QueryResult::{Row, Affected}` items with `executor.run(query)`:

<<< @/../tank-tests/src/query_builder.rs#batch [Rust]

> [!NOTE]
> ClickHouse, chDB, MongoDB, ScyllaDB, and Valkey do not support multi-statement batches. Execute one builder per call on those drivers.

*Coordinates locked. Ordnance assembled. Fire for effect.*
