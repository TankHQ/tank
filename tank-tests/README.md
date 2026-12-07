<div align="center">
    <img width="300" height="300" src="../docs/public/logo.png" alt="Tank logo: a circular gold emblem with a military tank and a database symbol" />
</div>

# tank-tests

Reusable integration test suite for [**Tank**: the Rust data layer](https://crates.io/crates/tank).

Instead of duplicating many nearly identical tests inside every driver crate, `tank-tests` centralizes them with feature flags so each driver can opt out gracefully skipping unsupported features.

📘 https://tankhq.github.io/tank

🖥️ https://github.com/TankHQ/tank

📦 https://crates.io/crates/tank-tests

## Purpose
- Ensures consistency: all drivers pass the same baseline CRUD, query, join, multi-statement and type coverage.
- Reduces maintenance: add a new scenario once, every driver benefits.
- Accelerates new driver development: run the suite early, disable what you have not implemented yet, iterate.

Each module focuses on a distinct aspect of Tank functionality. They are orchestrated by `execute_tests` in `src/lib.rs`.

## Feature Flags
The crate exposes opt-out feature flags ("disable-*") that skip entire capability families when a driver cannot yet support them.

| Flag                          | Skips tests that use                       |
| ----------------------------- | ------------------------------------------ |
| `disable-array-bindings`      | Prepared statement array parameter binding |
| `disable-arrays`              | Fixed-size arrays (e.g. `[u8; 13]`)        |
| `disable-case`                | `if` / `match` / `CASE` expressions        |
| `disable-glob`                | `GLOB` pattern matching                    |
| `disable-groups`              | `GROUP BY` aggregations                    |
| `disable-indexing`            | Array and list `[index]` expressions       |
| `disable-infinity`            | Infinite floating point values             |
| `disable-insert-select`       | `INSERT ... SELECT` statements             |
| `disable-intervals`           | Interval / duration value types            |
| `disable-joins`               | SQL join semantics                         |
| `disable-json-access`         | JSON `->` and `->>` key extraction queries |
| `disable-lambda`              | Lambda expressions (`FILTER`, `TRANSFORM`) |
| `disable-large-dates`         | Very large dates                           |
| `disable-large-decimals`      | Decimals beyond IEEE-754 double precision  |
| `disable-large-integers`      | `i128`, `u128` and full-range `u64` values |
| `disable-large-intervals`     | Very large interval values                 |
| `disable-lists`               | List/array-like dynamic collection types   |
| `disable-log10`               | `LOG10` math function                      |
| `disable-maps`                | Map containers (`HashMap`, `BTreeMap`)     |
| `disable-multiple-statements` | Statement batching                         |
| `disable-nested-collections`  | Nested collection values                   |
| `disable-old-dates`           | Historical date ranges                     |
| `disable-ordering`            | Explicit result ordering                   |
| `disable-references`          | Referential integrity                      |
| `disable-transactions`        | Transaction begin/commit/rollback coverage |
| `disable-updates`             | Plain `UPDATE` statements                  |

Use them from the driver crate's `Cargo.toml`:
```toml
[dev-dependencies]
tank-tests = { version = "x.y.z", features = ["disable-arrays", "disable-lists", "disable-maps"] }
```

## Setup
1. Add as a dev-dependency and invoke `execute_tests` in a `tokio::test`.
2. Call `init_logs()` to get structured output.
3. Wrap with a mutex to ensure effects do not overlap if the same test is executed twice against the same db.

```rust
#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use tank::{ConnectionPool, Driver, PoolConfig};
    use tank_mydb::MyDBDriver;
    use tank_tests::{execute_tests, init_logs};
    static MUTEX: Mutex<()> = Mutex::new(());
    #[tokio::test]
    async fn mydb() {
        init_logs();
        let _guard = MUTEX.lock().unwrap();
        let driver = MyDBDriver::new();
        let mut pool = driver
            .connect_pool("mydb://localhost:5555", PoolConfig::new())
            .await
            .expect("Could not connect to MyDB");
        execute_tests(&mut pool).await; // Runs all enabled modules sequentially
    }
}
```

## Logging Control
- `init_logs()` sets a test-friendly format and default WARN level (override via `RUST_LOG`).
- `silent_logs! { ... }` macro temporarily mutes logging for false positive error logs when they are expected.
