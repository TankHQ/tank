# Advanced Operations
###### *Field Manual Section 8* - Tactical Coordination

In the field, isolated units rarely win the battle. Coordination is key. Joins let you link data across tables like synchronized squads advancing under fire.
In Tank, a join is a first-class `Dataset`, just like a `TableRef`. Pass it to `.from()` of a `Sql().select(...)` query, fetch the selected rows, then process them with the composable [Stream API](https://docs.rs/futures/latest/futures/prelude/trait.Stream.html) you already know.

## Schema
Continuing with the `Operator` and `RadioLog` schema introduced earlier. The following examples show more advanced query capabilities: operations that go beyond simple CRUD while still avoiding raw SQL.

The SQL below uses PostgreSQL syntax. Other drivers choose their own column types.
::: code-group
<<< @/../tank-tests/src/operations.rs#operations-schema [Rust]
```sql [SQL]
CREATE TABLE IF NOT EXISTS operations.radio_operator (
    id UUID PRIMARY KEY,
    callsign TEXT NOT NULL,
    rank TEXT NOT NULL,
    enlistment_date DATE NOT NULL,
    is_certified BOOLEAN NOT NULL);

CREATE TABLE IF NOT EXISTS operations.radio_log (
    id UUID PRIMARY KEY,
    operator UUID NOT NULL REFERENCES operations.radio_operator(id),
    message TEXT NOT NULL,
    unit_callsign TEXT NOT NULL,
    tx_time TIMESTAMP WITH TIME ZONE NOT NULL,
    rssi SMALLINT NOT NULL);
```
:::

## Data
**Operators:**
| callsign    | rank  | enlisted   | is_certified |
| ----------- | ----- | ---------- | ------------ |
| SteelHammer | Major | 2015-06-20 | ✅ true      |
| Viper       | Sgt   | 2019-11-01 | ✅ true      |
| Rook        | Pvt   | 2023-01-15 | ❌ false     |

**Radio logs:**
| message                                  | unit_callsign | tx_time                | rssi |
| ---------------------------------------- | ------------- | ---------------------- | ---- |
| Radio check, channel 3. How copy?        | Alpha-1       | 2025-11-04T19:45:21+01 | -42  |
| Target acquired. Requesting coordinates. | Alpha-1       | 2025-11-04T19:54:12+01 | -55  |
| Heavy armor spotted, grid 4C.            | Alpha-1       | 2025-11-04T19:51:09+01 | -52  |
| Perimeter secure. All clear.             | Bravo-2       | 2025-11-04T19:51:09+01 | -68  |
| Radio check, grid 1A. Over.              | Charlie-3     | 2025-11-04T18:59:11+02 | -41  |
| Affirmative, engaging.                   | Alpha-1       | 2025-11-03T23:11:54+00 | -54  |

## Selecting & Ordering
The [`tank::cols!()`](https://docs.rs/tank/latest/tank/macro.cols.html) macro supports aliasing and ordering. When you only need raw columns, prefer the terse array `[Operator::callsign, Operator::service_rank, Operator::enlisted]` or `Operator::columns()` syntax.

Objective: strongest certified transmissions excluding routine radio checks.

<<< @/../tank-tests/src/operations.rs#operations-select-order

The select builder also supports `distinct()`, `group_by(expressions)`, `having(expression)` and `offset(n)`. An offset works with or without a limit: drivers whose syntax requires one add their own unbounded placeholder (SQLite, MySQL), and drivers that cannot express the clause ignore it.

## Expr
[`expr!()`](https://docs.rs/tank/latest/tank/macro.expr.html) parses a Rust-like expression into a typed AST that drivers translate into backend-specific queries. Use it for query conditions and, through [`cols!`](#cols), for projections.

It accepts a subset of Rust syntax with additional sentinel tokens for SQL semantics:
- `42`, `1.2`, `"Alpha"`, `true`, `NULL`, `[1, 2, 3]`, `(1, 2, 3)` literal values
- `#value` variable evaluation
- `RadioLog::signal_strength` column reference
- `Operator::id == #some_uuid` comparison: `==`, `!=`, `>`, `>=`, `<`, `<=`
- `!Operator::is_certified || RadioLog::signal_strength < -20` logical: `&&`, `||`, `!`
- `(a + b) * (c - d)` math operations: `+`, `-`, `*`, `/`, `%`
- `(flags >> 1) & 3` bitwise operations: `|`, `&`, `<<`, `>>`
- `[1, 2, 3][0]` array or map indexing
- `User::metadata -> "address" ->> "city"` JSON access (`->` value, `->>` scalar text, 0-based indices)
- `User::profile.age` struct field access
- `alpha == ? && beta > ?` prepared statement parameters
- `COUNT(*)`, `SUM(RadioLog::signal_strength)` function calls and aggregates
- `Operator::id as op_id` aliasing (column renaming)
- `PI` identifiers
- `col == NULL`, `col != NULL` null check, becomes `IS NULL`/`IS NOT NULL`
- `value != "ab%" as LIKE` pattern matching: becomes `value NOT LIKE 'ab%'` in SQL. Also supports `IN`, `REGEXP`, and `GLOB` (actual support depends on the driver)
- `Operator::callsign == #signs as IN`, becomes: `callsign IN ('Alpha', 'Bravo-2')`. Use `!=` for `NOT IN`, `NOT LIKE`, `NOT REGEXP` and `NOT GLOB`.
- `-(-PI) + 2 * (5 % (2 + 1)) == 7 && !(4 < 2)` combination of the previous
- `CAST((2 > 1) as i32)` casting expression (mind the parentheses), the type names are automatically converted by the driver
- `if RadioLog::signal_strength > -20 { "strong" } else { "weak" }` conditional: becomes `CASE WHEN rssi > -20 THEN 'strong' ELSE 'weak' END` (also supports `else if`)
- `match Operator::service_rank { "Pvt" => "recruit", "Cpl" | "Sgt" => "veteran", _ => "officer" }` conditional: becomes `CASE rank WHEN 'Pvt' THEN 'recruit' WHEN 'Cpl' THEN 'veteran' WHEN 'Sgt' THEN 'veteran' ELSE 'officer' END`.
- `|x, y| 2 * x + y` lambda expressions for higher-order functions such as `FILTER` and `TRANSFORM`.
- `CURRENT_TIMESTAMP_MS()` milliseconds since epoch. Each driver renders it in its own dialect: `CAST(EXTRACT(EPOCH FROM NOW()) * 1000 AS BIGINT)`, `(unixepoch('subsec') * 1000)`, `epoch_ms(current_timestamp)`, ...

Parentheses obey standard Rust precedence. Empty invocation (`expr!()`) yields `false`. Ultimately, the drivers decide if and how these expressions are translated into the specific query language.

## Cols
[`tank::cols!()`](https://docs.rs/tank/latest/tank/macro.cols.html) builds a slice of projection expressions (optionally ordered). Each item is an expression (parsed via [`expr!`](#expr)) or an ordered expression when followed by `ASC` or `DESC`.

Example of valid syntax
- `RadioLog::transmission_time`
- `Operator::service_rank as rank` aliasing
- `RadioLog::signal_strength + 10` expressions
- `AVG(RadioLog::signal_strength)` function calls
- `Order::tags[0] as first_tag` array or list indexing (0-based)
- `User::settings["theme"] as theme` map key access
- `User::profile.age` struct field access
- `User::metadata -> "address" ->> "city" as city` JSON key extraction
- `*` wildcard
- `COUNT(*)` counting
- `operations.radio_log.rssi` raw database identifier
- `Operator::enlisted DESC` ordering
- `AVG(ABS(Operator::enlisted - operations.radio_log.tx_time)) as difference DESC` combination of the previous

## Portable Functions

Only the functions below are accepted by the query builder. Names are matched case-insensitively and translated for each supporting driver. Unknown functions log an error and are not rendered: use raw SQL for dialect-specific functions or UDFs.

- **Aggregates**: `AVG`, `COUNT`, `MAX`, `MIN`, `SUM`
- **Null handling**: `COALESCE`, `NULLIF`
- **Strings**: `LOWER`, `UPPER`, `LENGTH`, `TRIM`, `LTRIM`, `RTRIM`, `CONCAT`, `REPLACE`
- **Basic math**: `ABS`, `ROUND`
- **Extended math**: `CEIL`, `FLOOR`, `SQRT`, `POW`, `EXP`, `LOG`, `LOG10`, `SIN`, `COS`, `TAN`, `ASIN`, `ACOS`, `ATAN`, `ATAN2`
- **Collections**: `FILTER(col, |x| pred)`, `TRANSFORM(col, |x| expr)`
- **Time**: `CURRENT_TIMESTAMP()`, `CURRENT_DATE()`, `CURRENT_TIMESTAMP_MS()`, `UNIX_TIMESTAMP_MS(ts)`, `YEAR(ts)`, `MONTH(ts)`, `DAY(ts)`, `HOUR(ts)`, `MINUTE(ts)`, `SECOND(ts)`

> [!NOTE]
> `LOG` is the natural logarithm (base e) and `LOG10` is base 10 across all drivers.
>
> `CURRENT_TIMESTAMP()`, `CURRENT_DATE()`, and `CURRENT_TIMESTAMP_MS()` return UTC values across all drivers.
>
> SQLite requires compile-time `SQLITE_ENABLE_MATH_FUNCTIONS` for the extended math functions, which is omitted from the bundled build. To link your own SQLite build instead, add `tank-sqlite` with `default-features = false` in `Cargo.toml`.

> [!NOTE]
> The Rust cast expression (`as`) can mean different things depending on context.
> Consider: `CAST((4 == (2, 3, 4, 5) as IN) as i64) as read`.
> Here, `as` has three different meanings:
> 1. Declares that `4 == (2, 3, 4, 5)` is actually `4 IN (2, 3, 4, 5)`.
> 2. Separates the cast target type from the expression being cast.
> 3. Gives a name to the resulting column (when used in a `SELECT`).

> [!WARNING]
> **Conditionals** (`if` and `match`) are not supported by:
> - ScyllaDB / Cassandra: CQL has no conditional expressions, the database rejects the query.
> - Valkey / Redis: the driver logs an error and does not render the expression.

## Structured Data Access

Structured column types each have their own accessor syntax in `expr!`, `cols!`, and `join!`:
- **Arrays and lists** (`[index]`): `Order::tags[0]`. Indexing is always 0-based across all drivers (translated to 1-based on PostgreSQL, DuckDB, and ClickHouse).
- **Maps** (`["key"]`): `User::settings["theme"]` on databases with map types (such as DuckDB, ClickHouse, MySQL, MariaDB, and MongoDB).
- **Structs and composites** (`.field`): `User::profile.age` on engines with struct or composite columns (emits `"profile"."age"` on DuckDB and `("profile")."age"` on PostgreSQL).
- **JSON** (`->` and `->>`): `User::metadata -> "address" ->> "city"`. Use `->` to extract a JSON value (keeping JSON `null` distinct from missing keys, so `col -> "k" != NULL` tests key existence) and `->>` to extract unquoted scalar text (mapping both missing keys and JSON `null` to SQL `NULL`). Chain `->` through nested objects and 0-based array indices, and wrap `->>` in `CAST(... as i32)` or `CAST(... as bool)` for typed comparisons.

Drivers translate JSON access to their native syntax (`->` / `->>` on PostgreSQL, SQLite, and DuckDB, `JSON_EXTRACT` / `JSON_VALUE` on MySQL and MariaDB, `JSONExtract*` on ClickHouse and chDB, and dot paths / `$arrayElemAt` / `$getField` on MongoDB):

<<< @/../tank-tests/src/structured_data.rs#structured-data-access

> [!WARNING]
> **JSON access** (`->` and `->>`) is not supported by ScyllaDB / Cassandra or Valkey / Redis.

## Update Queries
`Sql().update(dataset)` builds an `UPDATE`. Each item of `set` is an assignment, written with `==` and rendered as `=`:
```rust
use tank::{Entity, Sql, cols, expr};

let affected = executor
    .execute(
        Sql()
            .update(RadioLog::table())
            .set(cols!(RadioLog::signal_strength == -40))
            .where_expr(expr!(RadioLog::unit_callsign == "Alpha-1"))
            .build(&executor.driver()),
    )
    .await?;
```
The value can be a literal, a parameter or an expression where the engine supports it (CQL accepts column arithmetic only for counters). Without `where_expr`, every row is updated, which engines that require a key in the condition (CQL) reject. Targets render unqualified, as SQL requires. MongoDB and Valkey have no plain `UPDATE`. Use `save()` (or `insert_into(...).update()`) there.

`Sql().insert_into(table).select(columns)` copies rows with `INSERT ... SELECT` and continues like any select, so `where_expr`, `group_by`, `having`, `order_by`, `limit`, `offset` and `distinct` all apply. The selected columns match the table columns by position:
```rust
executor
    .execute(
        Sql()
            .insert_into(RadioLog::table())
            .select(RadioLog::columns())
            .from(RadioLog::table())
            .where_expr(expr!(RadioLog::signal_strength > -60))
            .build(&executor.driver()),
    )
    .await?;
```

Rows can also be written explicitly, without an entity. `columns` names them and `values` takes rows of expressions, such as the placeholders of a prepared statement:
```rust
let query = Sql()
    .insert_into("radio_log")
    .columns(["id", "message"])
    .values([cols!(?, ?), cols!(?, ?)])
    .build(&executor.driver());
```

Calling `.update()` on an insert turns it into an upsert on the table primary key, which is what `Entity::save` builds.

## Performance Notes
- Request only the necessary columns.
- Always prefer setting a `limit` on the query when it makes sense.

*Units in position. Advance. Tank out.*
