# Tank Development Guide

Keep this file updated. Add invariants and constraints that were expensive to obtain and a future session might plausibly need. Remove anything stale or obvious from reading the code.

## Workspace

- `tank`: Public facade re-exporting `tank-core` and `tank-macros`.
- `tank-core`: Traits (`Driver`, `Executor`, `Connection`, `Transaction`, `Entity`, `Row`, `AsValue`, `SqlWriter`), `Value<'a>`, and query builders.
- `tank-macros`: `#[derive(Entity)]`, `expr!`, and `join!` proc-macros.
- `tank-tests`: Shared integration suite run by every driver's `tests/`. It is driver-agnostic: no file in `tank-tests/` or `tests/` may import a driver crate or name a driver-specific Rust type. Those assertions belong in that driver's `tests/`.
- Drivers: `tank-postgres`, `tank-sqlite`, `tank-duckdb`, `tank-chdb`, `tank-clickhouse`, `tank-mysql`, `tank-mongodb`, `tank-scylladb`, `tank-valkey`. Template: `tank-yourdb`.

## Validation & Docs

- Toolchain: stable Rust 1.95+ for most crates, nightly Rust (1.103+, 2026-12+) for `tank-postgres` because `wtx` 0.53 uses `#![feature(random, return_type_notation)]` and `from_ascii_bytes`.
- Always run `./test.sh` after changes. It runs `cargo check`, then `cargo test -p <crate> --all-targets` independently per workspace member, preserving each driver's `tank-tests` feature combination. Partial runs or `cargo test --workspace` do not replace `./test.sh`.
- Whenever a feature flag is added to `tank-tests/Cargo.toml`, document it in `tank-tests/README.md`.
- Prefer named-region source includes (`<<< @/../tank-tests/src/...#region`) for tested documentation snippets. Keep remaining copies synchronized with `tank-tests/src/` and duplicated README content aligned with `docs/01-introduction.md` and `docs/02-getting-started.md`.

## Code Style & API

- Never panic in production code, for any reason. Return errors for recoverable failures, or log and return (or ignore and continue) when there is no useful caller. Do not use `unwrap`, `expect`, `panic!`, `unreachable!`, `todo!`, `unimplemented!`, or asserting macros outside tests and compile-time proc-macro code. Prefer `let ... else`, `?`, `match`, and checked access like `get` over indexing.
- Run `cargo fmt` at the end of each session. Do not remove blank lines between methods, add them when it makes sense.
- Write one `use` declaration per root (`std`, each external crate, `crate`, etc.) and merge everything below it into nested groups with no blank lines inside a group. Keep two groups (`use` first, then `pub use`) separated by one blank line.
- Put feature-gated imports inside a single `#[cfg(feature = "...")]` `use { ... }` block per feature rather than gating each item separately.
- Place `use` declarations at the top of the file or enclosing `mod`, not inside functions or blocks, unless in a doc example or a `#[cfg(...)]`-gated scope.
- Import from `tank` re-exports rather than `tank_core` (never mixing both) outside `tank-core` and drivers, and qualify paths inline only to resolve name collisions (for example `tokio_postgres::Row`).
- Use full, descriptive variable names instead of abbreviations.
- Call `max`, `min`, and `cmp` as two-argument functions (`Ord::cmp(&a, &b)`, `cmp::max(a, b)`, `f64::min(a, b)`), never as methods (`a.max(b)`).
- Prefer `std::fmt::Display` and `std::str::FromStr` for string conversions on new enums and types instead of custom `as_str` or `parse` methods.
- Organize each file around its root type in depth-first pre-order: declare the root type first (not referenced by any other type in the file), then recursively declare each supporting type in the order it first appears in its parent's fields or variants before moving to the next sibling. Order `impl` blocks as: inherent `impl`s by increasing complexity and specificity, `Default`, tank domain trait `impl`s from most specific to most general (`Connection` before `Executor`), instrumental `std` trait `impl`s (`Send`, `Sync`, `Debug`, `Display`), `Drop`, and finally conversion `impl`s (`From`, `TryFrom`).
- Put type-specific helpers and constants in the relevant `impl`, not at module scope, even when private. Only genuinely shared, type-independent helpers belong in `util.rs`.
- Keep public traits (`Driver`, `Executor`, `Row`, `Entity`, `AsValue`) free of driver-specific, macro-internal, or optimization helpers.
- When a `match` has less common variants, handle them in a local `#[inline(never)]` function inside the fallback arm so the hot function stays small for I-cache fit and inlining: bind `let res = fallback(...);`, define `fn fallback` immediately after, then finish cleanup and return `res`. Reserve `#[cold]` for errors or genuinely exceptional paths, not data-type fallbacks that can be hot on workloads heavy on those types.
- Prefer iterator and stream combinators and direct data flow over verbose state machines or extra helper types.
- Keep fixes small and local. Reuse existing structs and functions, avoid short single-use helpers that add unnecessary concepts, and avoid adding helpers, state, or production APIs just for tests.
- Put tests in `tests/` (never in `src/`), testing the public interface. Keep test function names short with at most three underscore-separated words.
- Comments explain non-obvious invariants, ABI/LLVM constraints, or protocol subtleties, not obvious behavior. Keep them to 1-3 lines, splitting long comments at sentence boundaries.
- Never use semicolons or any non-ASCII dash character in prose or comments. Use a period, comma, colon, or ASCII dash instead. Semicolons remain fine inside code blocks and inline code. Keep documentation prose short and direct.

## Value Layout (`tank-core/src/value.rs`, `tank-core/src/interval.rs`)

- Preserve `size_of::<Value>() == 32` and `align_of::<Value>() == 8`, enforced by `tests/value.rs::value_layout_compact`. Unboxed payloads must not exceed 24 bytes, or 16 bytes when niche-free and 16-byte aligned.
- Keep large variants boxed: `Int128(Option<Box<i128>>)`, `UInt128(Option<Box<u128>>)`, `Array(Option<Box<[Value<'a>]>>, Box<CollectionType<'a>>)`, `List(Option<Box<[Value<'a>]>>, Box<CollectionType<'a>>)`, `Map(Option<Box<HashMap<Value<'a>, Value<'a>>>>, Box<MapType<'a>>)`, `Struct(Option<Box<[(String, Value<'a>)]>>, Box<StructType<'a>>)`.
- Keep `Value::Json(Option<JsonValue>)` inline (`serde_json::Value`'s niche keeps `Option` at 24 bytes).
- Keep `Interval` at 16 bytes, aligned to 8 (`nanos: i64`, `days: i32`, `months: i32`) so `Option<Interval>` fits inline in `Value::Interval`. Use `i128` intermediates only when `nanos` overflows `i64`.

## Streams & Borrowing (`tank-core/src/executor.rs`, `tank-core/src/lib.rs`)

- `Executor::run` returns `impl Stream<Item = Result<QueryResult<impl Row + 's>>> + Send`. `Executor::fetch` returns `impl Stream<Item = Result<impl Row + 's>> + Send` (default `Fetched<S>` filters affected counts without `async_stream!`, hot drivers override it to avoid `QueryResult::Row` wrapping).
- Bound rows to `&'s mut self` so drivers can borrow wire/column buffers and connection-cached `RowLabels` (`Arc<[String]>`) without per-row allocations or copies.
- Avoid `async_stream::try_stream!` in hot drivers: await execution once in a `#[cold] #[inline(never)]` init path, then step rows inline in `poll_next`.
- Box very large stream generators if a debug build risks stack overflow.
- `tank` does not re-export third party crates (`anyhow`, `futures`, or `stream`). `tank-core` re-exports `futures` and `futures::Stream` (outside `__export`, so `tank` does not expose them) for driver macros like `impl_executor_transaction!`. Drivers, tests, and docs depend on `futures` and `anyhow` directly. Generated code from `tank-macros` and exported `macro_rules!` must not require third party crates in the caller crate (use `::tank::Error::msg` in `tank-macros` and `::tank_core::futures::Stream` in `impl_executor_transaction!`).

## Entity Decoding & LLVM/ABI Constraints

`Value` (32 bytes) exceeds the x86-64 System V 16-byte register return limit, so non-inlined returns of `Value<'a>`, `Option<Cow<'_, Value<'_>>>`, and `Result<Value<'a>>` use a hidden stack `sret` slot. Preserve these invariants so SROA and Mem2Reg keep `Entity::from_row` in SSA registers:

- **Positional & byte-slice decoding** (`tank-macros/src/from_row_trait.rs`): Check `row.labels()` against the entity's column names first to unroll indices `0..N`. For arbitrary column order/subsets, match `as_bytes()` against byte-string patterns (`b"..."`) rather than `&str` literals so LLVM emits register loads instead of `bcmp`.
- **Ownership & drop glue** (`tank-core/src/as_value.rs`): For scalar fast paths, `mem::forget` non-owning `Value`s after extracting the payload to elide opaque `Value::drop` checks. On mismatched variants, pass `&mut other` into a local `#[inline(never)]` `fallback` helper that calls `mem::take(value)`, then `mem::forget(other)` so the hot path stays in registers.
- **Optional values** (`tank-core/src/as_value.rs`): Keep `if same` and `if v.is_null()` as separate checks so SimplifyCFG does not hoist the null check and block JumpThreading.
- **Inline hot predicates, outlined fallbacks**: Keep hot `Value` predicates like `is_null` `#[inline(always)]`. Reserve `#[cold]` for genuine errors, not data-type conversion fallbacks.
- **Distinct return types on outlined helpers**: An `#[inline(always)]` large-type return calling an `#[inline(never)]` fallback with the same return type forwards the caller's `sret` slot and blocks SROA. Keep distinct return types (for example `Row::value -> Option<Cow<'_, Value<'_>>>` vs `decode_fallback -> Option<Value<'a>>`, `Option<T>::decode_value -> Result<Option<T>>` vs `fallback -> Option<Result<T>>`, `poll_next -> Poll<Option<Result<T>>>` vs `poll_init -> Poll<Result<()>>`).
- **Keep `BOOL` inline in `Row::value`** (`tank-postgres/src/rows.rs`, `tank-duckdb/src/column.rs`): `Value`'s `u8` tag occupies `0..1` and `Int32`'s `Option` discriminant occupies `4..8`. Writing `Value::Boolean(Option<bool>)` at `1..2` splits the `1..4` gap into legal `i8` + `i16` slices so Mem2Reg eliminates the unpromotable `[3 x i8]` stack copy.
