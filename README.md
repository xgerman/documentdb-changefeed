# DocumentDB Changefeed

An experimental, separately installable collection `watch()` provider using
PostgreSQL logical decoding and DocumentDB's existing aggregation/cursor UDF.
The reference supports **inserts and deletes with default replica identity**,
plus operator updates and replacements, per-event resume, independent
readers, and filtered batches.
The provider does not chain hooks.

**Not production-ready.** Positional updates, pre-images, timestamp starts,
distribution, absent-namespace watches, archives, and durable failover are
unsupported. Ordinary `watch()` activates capture only on the requested existing
collection, with an owned slot and automatic bounded retention.
Unsupported mutations fail explicitly rather than disappear.

See [the design and delivery boundary](docs/logical-reference.md).
See [the update/replacement design](docs/update-events.md) for capture policy,
applied update descriptions, and transactional logical messages.
See [demand activation and retention](docs/demand-capture.md) for lifecycle,
ownership, migration, and explicit feature gaps.
The provider builds against PostgreSQL 16/17/18. Real collection and client
integration are validated on PostgreSQL 17.

## Install into DocumentDB Local

See [the container installation guide](docs/documentdb-local.md). The extension
must be preloaded after DocumentDB in each serving backend. With the required
server settings in place, installation makes `watch()` available without feed
registration. No collection is captured until requested.

`documentdb_changefeed.resume_retention` defaults to `24h` and can be shortened
through server configuration and reload. It bounds history age and the idle
capture grace period. Resource limits can expire history sooner.

Run the complete reference proof in a disposable container, with no host ports:

```sh
CONTAINER_RUNTIME=podman PG_MAJOR=17 \
  DOCUMENTDB_IMAGE=ghcr.io/documentdb/documentdb/documentdb-local:pg17-0.117.0 \
  CHANGEFEED_LOGICAL_TEST=1 bash scripts/test-container.sh
```

This runs installation checks, logical insert/delete and update/replacement
regressions, schema upgrade, authenticated client
`watch()`/`getMore` without registration, demand/expiry/cleanup regressions,
and retained-token replay after a primary restart.
Use `CONTAINER_RUNTIME=docker` for Docker.
The integration image preserves the packaged DocumentDB backend and gateway,
installs the BSON runtime library, and updates PostgreSQL within its major to
match the current development headers.

## Current watch limits

This is a single-primary reference, not a complete change-stream implementation.

| Area | Supported boundary or remaining gap |
| --- | --- |
| Namespace | Existing, unsharded collections only. Create the collection before opening `watch()`. A watch on a missing collection returns code 115 and creates neither a collection nor a pending subscription. Creating it later does not revive that failed watch. |
| Scope and lifecycle | Database/cluster watches, DDL events, and drop/rename invalidation events are unsupported. |
| Event contents | Pre-images and document lookup modes are unsupported. Positional updates are rejected. Pipeline updates are reported as replacements, not operator update descriptions. |
| Starting and resuming | Per-event `resumeAfter` is covered. Timestamp starts and `startAfter` are unsupported. Writes before slot creation are outside the capture history. Tokens are scope-checked reference tokens, not an authenticated or stable production format. |
| Retention | `documentdb_changefeed.resume_retention` accepts 1 second through 24 hours, default 24 hours. Successful polls renew idle demand, not the age of old events. WAL budgets and the 256 MiB retained-scan limit can discard history sooner; expired history fails explicitly. |
| Capacity and concurrency | Each retained collection owns one logical slot. Slots and background workers must be provisioned. Reads on the same feed serialize; decoding has a 64 MiB output budget. Opening or polling after writes in the same transaction is rejected. |
| Recovery | Replay after restarting the same primary with its slots intact is covered. Sharding, replica reads, durable failover, and archive recovery are unsupported. |
| Installation and removal | Preloading, logical WAL, and server restart prerequisites remain. The extension cannot coexist with another owner of its serving UDF or availability hook. Unregister owned feeds before `DROP EXTENSION` so their slots and capture can be cleaned up. |

Unwatched collections receive no plugin capture trigger or update-description
activation, but PostgreSQL still generates its normal WAL. Closing a cursor
does not immediately stop capture: owned feeds remain until their idle grace
period expires, with periodic cleanup. Administrator-owned manual slots are
never advanced or dropped automatically.

## Client tests and known failures

[`tests/watch.js`](tests/watch.js) is the committed **mongosh** integration test.
[`tests/watch_reference.py`](tests/watch_reference.py) starts the packaged gateway
and invokes `mongosh --file tests/watch.js`. The logical container run above
executes it without manual feed or slot registration. It covers authenticated
CRUD events, concurrent first subscriptions, independent readers, filtering,
exclusive resume, replacements, pipeline classification, and operator no-ops.

The public `documentdb/functional-tests` suite is separate. Its normal capability
probe is blocked by the pinned gateway returning `{ok: 1}` for `whatsmyuri`
without the required string `you`. This is a gateway compatibility gap, not a
passing or skipped-success result.

A diagnostic run of four unchanged public CRUD smoke tests at revision
`417748913ff9dac132f32c146f9eb514eba82538` used a temporary, local-only workaround
for that probe. Against PostgreSQL 17.12, DocumentDB/core 0.117-0 and this
extension's 0.2.0 schema, update, replacement, and delete passed. Insert failed
because it opens a watch before creating its collection. The workaround is not
part of this repository, and these results are **not a stock-suite or full-suite
pass**. Broader public change-stream coverage remains unverified.

## Build compatibility and installation checks

CI compiles the provider and checks the public headers on PostgreSQL 16, 17,
and 18. These are build checks, not cross-version runtime validation:

```sh
podman build --build-arg PG_MAJOR=16 -t localhost/documentdb-changefeed-build:pg16 .
podman build --build-arg PG_MAJOR=17 -t localhost/documentdb-changefeed-build:pg17 .
podman build --build-arg PG_MAJOR=18 -t localhost/documentdb-changefeed-build:pg18 .
```

The separate installation job checks that a missing preload produces an explicit
readiness error and that uninstalling the extension preserves collection reads:

```sh
CONTAINER_RUNTIME=podman CHANGEFEED_LOGICAL_TEST=0 bash scripts/test-container.sh
```

Integration tests run against the packaged DocumentDB 0.117-0 backend and
gateway on PostgreSQL 17. Live collection integration on PostgreSQL 16 and 18
remains unverified. All build and test dependencies stay inside containers.
