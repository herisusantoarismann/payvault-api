# ADR 0001: BIGINT IDR Money Representation and Immutable Double-Entry Ledger

- **Status:** Accepted
- **Date:** 2026-12-21

## Context

PayVault manages product prices, checkout totals, user wallet balances, and inter-user transfers. Using floating-point types (`FLOAT`, `DOUBLE`, IEEE 754 `f64`) introduces rounding inaccuracies (for example, `0.1 + 0.2 != 0.3`). Updating a single mutable balance column without an audit trail also makes discrepancies impossible to trace or reconcile after bugs, retries, or partial failures.

## Decision

1. **Store all monetary amounts as `BIGINT` (`i64`) in smallest currency unit (IDR).**
   - Applied across `products.price_idr`, `orders.total_amount`, `order_items.unit_price`, `accounts.cached_balance`, and `ledger_entries.amount`.
   - Zero floating-point arithmetic is permitted in pricing or balance paths.
2. **Use an append-only double-entry ledger (`ledger_entries`) paired with `accounts.cached_balance`.**
   - Every balance movement inserts balanced rows sharing a single `transaction_id` (`-amount` debit, `+amount` credit), including system accounts (`user_id IS NULL`, e.g. `SYSTEM_CLEARING`).
   - `ledger_entries` rows are immutable (never `UPDATE`d or `DELETE`d).
   - `accounts.cached_balance` serves fast `GET /api/wallet` reads and atomic conditional debits (`WHERE cached_balance >= $1`).
3. **Continuously verify the zero-sum invariant in `src/bin/worker.rs`.**
   - A periodic audit checks `SUM(amount) = 0` globally and per `transaction_id`.
4. **Enforce consistent lock ordering (`ORDER BY id ASC FOR UPDATE`) on `accounts`.**
   - Prevents deadlocks under concurrent bidirectional transfers (`A -> B` and `B -> A`).

## Consequences

- **Positive:** Exact integer arithmetic, complete financial auditability, fast O(1) balance reads, and deterministic deadlock prevention.
- **Negative / Trade-offs:** Slightly higher write volume (2 ledger rows per movement) and the requirement that all manual/dev balance seeds go through balanced double-entry transactions rather than direct `UPDATE accounts`.

## Alternatives Considered

- **`NUMERIC` / `DECIMAL`:** Exact, but heavier and slower than `BIGINT` for whole-unit IDR.
- **Single mutable `balance` column:** Simpler, but loses audit history and cannot detect silent drift.
