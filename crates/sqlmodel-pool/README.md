# sqlmodel-pool

Structured-concurrency-aware connection pooling.

## Role in the SQLModel Rust System
- Budget-aware acquisition via Cx timeouts and cancellation.
- Health checks and lifecycle management for connections.
- Works with any sqlmodel-core::Connection implementation.

## Usage
Most users should depend on `sqlmodel` and import from `sqlmodel::prelude::*`.
Use this crate directly if you are extending internals or building tooling around the core APIs.

## Acquisition deadlines and cancellation

`Pool::acquire` uses one absolute deadline: the earlier of
`PoolConfig::acquire_timeout_ms` and the caller's `Cx` budget deadline. The
budget covers waiting for capacity, opening a connection, the checkout ping,
and closing rejected connections. Retrying an unhealthy idle connection does
not restart the clock. Deadline expiry returns `PoolErrorKind::Timeout` and
increments `PoolStats::timeouts` once; cancellation before that deadline
returns `Outcome::Cancelled`.

The pool registers its own timer and cancellation wakeups, so a driver whose
ping never wakes cannot turn a finite acquisition timeout into an indefinite
wait. On timeout, cancellation, or a dropped acquisition future, an in-flight
validation connection is discarded before its active/total slot is released.
It is never returned to the idle queue. Pending-request accounting is also
released on every exit. Cancellation and panic outcomes from validation are
propagated, while ordinary failed pings retire the connection and retry within
the remaining budget.

These protections bound the failure described in
[issue #43](https://github.com/Dicklesworthstone/sqlmodel_rust/issues/43), and
SQLModel 0.6.0 aligns the full workspace on Asupersync 0.6.2 so PostgreSQL
connections migrate cleanly and reuse their original backend across
current-thread runtime exits while retaining bounded checkout validation and
retirement safeguards.

## Routing factories and complete shard acquisition

`ReplicaPool` passes `ReplicaTarget::Primary` or `ReplicaTarget::Replica(index)`
to each acquisition factory. `ShardedPool` passes the selected shard name.
Choose the corresponding owned connection configuration before returning the
factory's future. Each pool then reuses only its own connections.

`ShardedPool::acquire_for_query` returns an `Outcome` containing a lease for every
selected shard. A failure, cancellation, or panic outcome stops acquisition,
releases earlier leases, and propagates unchanged. Duplicate targets are acquired
once in sorted order; unknown or empty targets fail before any connections open.
This is complete acquisition, not a distributed transaction across shards.

## Links
- Repository: https://github.com/Dicklesworthstone/sqlmodel_rust
- Documentation: https://docs.rs/sqlmodel-pool
