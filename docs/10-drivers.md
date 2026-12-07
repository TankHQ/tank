---
description: Create driver
keywords: create a driver
---

# Driver Creation
###### *Field Manual Section 10* - Armored Engineering

Opening a new battlefront means forging a custom **Driver** - the armored bridge between Tank's high-level abstractions and a database engine's trenches (type mapping, prepared semantics, transaction doctrine). This section boots a driver crate from cold steel to live fire, then certifies it on the shooting range (`tank-tests`).

## Mission Objectives
- Stand up a new `tank-<backend>` crate
- Implement core traits: `Driver`, `Connection` + `Executor`, `Transaction` + `Executor`, `Prepared`, `SqlWriter`
- Specialize dialect printing (override only what diverges from the default functions)
- Integrate with shared test suite (`tank-tests`), gate unsupported munitions with feature flags
- Ship a lean, consistent crate aligned with existing armor plating

## Architecture
A driver is a thin composite of five parts:
| Trait         | Purpose                                                                            |
| ------------- | ---------------------------------------------------------------------------------- |
| `Driver`      | Public entry point for all the database abstractions                               |
| `Connection`  | Live session running queries and possibly starting a transaction                   |
| `Transaction` | Abstraction over transactional database capabilities, borrows mutably a connection |
| `Prepared`    | Owns backend-specific executable query state, binds positional parameters          |
| `SqlWriter`   | Converts Tank's operations and semantic AST fragments into backend query language  |

All other machinery (entities, expressions, joins) already speak through these interfaces.

## Forge the Crate
Create `tank-yourdb` in your favorite source repository.

`Cargo.toml` template (adjust backend dependency + features):

<<< @/../tank-yourdb/Cargo.toml

## Steps
### 1. The Driver Shell
<<< @/../tank-yourdb/src/driver.rs

### 2. Connection + Executor
Responsibilities:
- Validate and parse URL (enforce `yourdb://` prefix) (`Self::sanitize_url`).
- Open backend session(s) (pool if applicable)
- Implement `do_prepare` for raw SQL preparation, if supported, and `run` to stream `QueryResult::{Row,Affected}`
- Return `false` from `accepts_multiple_statements` on executors that cannot accept statement batches.
- Override `batch_size` when the server limits a request below `MAX_BATCH_SIZE` (15 MiB). MySQL uses `max_allowed_packet`, ScyllaDB its batch threshold.
- Optionally implement fast-path bulk `append` (DuckDB style)

Skeleton:

<<< @/../tank-yourdb/src/connection.rs

### 3. Prepared Statements
Implement parameter binding according to the backend type system. Convert each Rust value (via `AsValue`) into the native representation. The trait covers `bind` (append the next value), `bind_index` (set a 0-based position), `clear_bindings` and `is_empty`.

Keep one doctrine in mind: a `Prepared` value is driver-local executable state, not portable SQL text. Make `Display`/`Debug` useful for diagnostics and errors, but execute prepared handles through the owning driver.

<<< @/../tank-yourdb/src/prepared.rs

### 4. SQL Writer (`SqlWriter`)

The writer is split by concern across five traits, all in `tank-core`:

| Trait                 | Writes                                                                               |
| --------------------- | ------------------------------------------------------------------------------------ |
| `SqlCoreWriter`       | Identifiers, table and column references, type names. Declares `as_dyn`              |
| `SqlValueWriter`      | Literals: strings, numbers, date/time, intervals, UUIDs, IPs, lists, maps, JSON      |
| `SqlExpressionWriter` | Operands, operators and precedence, functions, `CASE`, `CAST`                        |
| `SqlFragmentWriter`   | Building blocks of statements: joins, column definitions, pagination, upsert clauses |
| `SqlWriter`           | Complete statements: `write_create_table`, `write_select`, `write_insert`,           |
|                       | `write_update`, `write_delete`, `write_drop_table` and transactions                  |

Callers emitting complete statements only need `SqlWriter` in scope, which requires the other four. A driver implements `SqlCoreWriter` (including `as_dyn`) and the traits it overrides, then opts into the rest with empty `impl` blocks.

Override only differences from the generic fallback:
- Identifier quoting style
- Column type mapping
- `type_override` via `write_column_overridden_type`, keyed by the driver name (`postgres`/`postgresql`, `sqlite`, `mysql`, `mariadb`, `duckdb`, `clickhouse`, `scylladb`, `cassandra`)
- Literal escaping quirks (BLOB, INTERVAL, UUID, INET, arrays)
- Parameter placeholder (override `write_question_mark`) if not `?`
- Schema operations (override as no-ops if the engine lacks schemas, as SQLite does)
- Pagination syntax via `write_limit_offset` if an offset needs a limit or different keywords
- Upsert syntax via `write_insert_update_fragment` if divergence

Every hook receives a `&mut Context` describing where in the statement it is writing: the current `Fragment` (`SqlSelectWhere`, `SqlJoin`, `Casting`, `Json`, and so on), the table in scope and whether columns are qualified. Use `switch_fragment` when one statement nests another, such as a `SELECT` doing the work of an `INSERT`.

Call writer methods directly. Overrides are dispatched normally. Use `self.as_dyn()` when passing the writer to an expression or dataset interface that requires a trait object, and in a default method that must reach a method declared on a sibling trait. The generic fallback is [`GenericSqlWriter`](https://docs.rs/tank/latest/tank/struct.GenericSqlWriter.html), call it to reuse a default implementation inside an override.

Tip: Check the default methods of the writer traits in `tank-core` when overriding dialect behavior.

<<< @/../tank-yourdb/src/sql_writer.rs

### 5. Transactions
- Implement a `YourDBTransaction<'c>` type holding a mutable borrow of the connection.
- Provide `commit()` and `rollback()` methods, ensure resource release.
- Expose via the `Driver`'s associated `Transaction<'c>` type

If not supported, return relevant error messages in related functions and enable `disable-transactions` in `tank-tests`.

### 6. Test Certification
Add an integration test `tests/yourdb.rs`:

<<< @/../tank-yourdb/tests/yourdb.rs

Enable feature flags to disable specific functionality until green.

### Feature Flags
`tank-tests` exposes opt-out switches to avoid testing the driver on unsupported features:
- `disable-array-bindings`: prepared statement array parameter binding not supported
- `disable-arrays`: fixed-size arrays (example: `[u8; 13]`)
- `disable-case`: conditional expressions (`if`, `match`, `CASE`) not supported
- `disable-glob`: `GLOB` pattern matching not supported
- `disable-groups`: `GROUP BY` SQL semantic not supported
- `disable-indexing`: array and list `[index]` expressions not supported
- `disable-infinity`: infinite values for floating point numbers
- `disable-insert-select`: `INSERT ... SELECT` not supported
- `disable-intervals`: interval / duration value types
- `disable-joins`: SQL join semantics
- `disable-json-access`: JSON `->` and `->>` key extraction queries not supported
- `disable-lambda`: lambda expressions (`FILTER`, `TRANSFORM`) not supported
- `disable-large-dates`: very large dates unsupported
- `disable-large-decimals`: decimals beyond IEEE-754 double precision unsupported
- `disable-large-integers`: `i128`, `u128`, or full-range `u64` values unsupported
- `disable-large-intervals`: disable testing very large interval values
- `disable-lists`: dynamic list/array-like collections absent
- `disable-log10`: `LOG10` math function not supported
- `disable-maps`: avoid testing `HashMap`, `BTreeMap`
- `disable-multiple-statements`: statement batching unsupported
- `disable-nested-collections`: selected nested-collection cases unsupported. Multidimensional array tests are controlled by `disable-arrays`
- `disable-old-dates`: historical date ranges unsupported
- `disable-ordering`: ordered result sets unsupported
- `disable-references`: foreign keys not enforced
- `disable-transactions`: no transactional support
- `disable-updates`: plain `UPDATE` statements not supported

### 7. Tactical Checklist
- URL prefixes enforced, every alias listed in `Driver::NAME` with the primary name first, as in `&["mysql", "mariadb"]`
- `prepare` handles multiple statements cleanly, or rejects them with an explicit error
- Streams drop promptly (no leaked locks or file handles)
- For SQL-text drivers, `SqlWriter` prints multi-statement sequences with proper separators and terminal `;`
- Upsert path (`save()`) works if PK exists, with a documented fallback if not supported

Remove a flag the moment your driver truly supports the capability. Each removed flag unlocks corresponding test sorties.

## Performance Notes
- Prefer streaming APIs over buffering entire result sets.
- Implement backend bulk ingestion if native (like DuckDB's appender) for `append()`.
- Reuse prepared statements internally if engine offers server-side caching.

## Errors
Return early with rich context:
- Return errors for recoverable failures rather than panicking
- Wrong URL prefix: immediate `anyhow!("YourDB connection URL must start with yourdb://")`
- Prepare failure: attach truncated query text (`truncate_long` style) to context
- Bind failure: specify parameter index and offending value type

*Forge the chassis. Calibrate the barrel. Roll new armor onto the field.*
