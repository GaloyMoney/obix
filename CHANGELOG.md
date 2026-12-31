# [obix release v0.22.8](https://github.com/GaloyMoney/obix/releases/tag/0.22.8)



### Miscellaneous Tasks

- Bump es-entity to 0.25.0 and job to 0.22.5 (#226)

# [obix release v0.22.7](https://github.com/GaloyMoney/obix/releases/tag/0.22.7)



### Miscellaneous Tasks

- Bump es-entity to 0.24.6, job to 0.22.4, and update dependencies (#224)

# [obix release v0.22.6](https://github.com/GaloyMoney/obix/releases/tag/0.22.6)



### Bug Fixes

- Detach pg_listener and periodic outbox batch spans (#221)

# [obix release v0.22.5](https://github.com/GaloyMoney/obix/releases/tag/0.22.5)



### Bug Fixes

- Insert-lane head advances only after its rows are broadcast (#220)

# [obix release v0.22.4](https://github.com/GaloyMoney/obix/releases/tag/0.22.4)



### Bug Fixes

- Request a backfill only on proof of a gap (#218)

### Performance

- Decode persisted payloads and tracing context directly from JSONB bytes (#216)

# [obix release v0.22.3](https://github.com/GaloyMoney/obix/releases/tag/0.22.3)



### Bug Fixes

- Reject payload integers outside the 64-bit range at write time (#213)

# [obix release v0.22.2](https://github.com/GaloyMoney/obix/releases/tag/0.22.2)



### Performance

- Serialize persisted payloads via RawValue instead of serde_json::Value (#211)

# [obix release v0.22.1](https://github.com/GaloyMoney/obix/releases/tag/0.22.1)



### Features

- Bounded forward window and lossless cache-fill (#210)

# [obix release v0.22.0](https://github.com/GaloyMoney/obix/releases/tag/0.22.0)



### Features

- [**breaking**] Add prefix-aware migrator and delegate job migrations (#205)

# [obix release v0.21.3](https://github.com/GaloyMoney/obix/releases/tag/0.21.3)



### Miscellaneous Tasks

- Drop sqlx tls-rustls-ring and bump es-entity and job (#208)

# [obix release v0.21.2](https://github.com/GaloyMoney/obix/releases/tag/0.21.2)



### Bug Fixes

- Move abandonment_proof_passed default impl onto MailboxTables (#206)

# [obix release v0.21.1](https://github.com/GaloyMoney/obix/releases/tag/0.21.1)



### Features

- Opt-in full batches while a subscriber catches up (#204)

# [obix release v0.21.0](https://github.com/GaloyMoney/obix/releases/tag/0.21.0)



### Miscellaneous Tasks

- [**breaking**] Adopt es-entity 0.24.0 and job 0.21.0 span parents (#200)

# [obix release v0.20.0](https://github.com/GaloyMoney/obix/releases/tag/0.20.0)



### Miscellaneous Tasks

- [**breaking**] Move to sqlx 0.9.1, es-entity 0.23.0 and job 0.20.2 (#201)

# [obix release v0.19.4](https://github.com/GaloyMoney/obix/releases/tag/0.19.4)



### Performance

- Read each payload once when backfilling (#199)

# [obix release v0.19.3](https://github.com/GaloyMoney/obix/releases/tag/0.19.3)



### Features

- Add opt-in persistent batch windows (#197)

### Miscellaneous Tasks

- Bump syn (#195)

# [obix release v0.19.2](https://github.com/GaloyMoney/obix/releases/tag/0.19.2)



### Bug Fixes

- The caught-up barrier asks resume_from before reporting caught up (#196)

# [obix release v0.19.1](https://github.com/GaloyMoney/obix/releases/tag/0.19.1)



### Features

- Singleton subscribers choose where each run resumes (#194)

# [obix release v0.19.0](https://github.com/GaloyMoney/obix/releases/tag/0.19.0)



### Miscellaneous Tasks

- [**breaking**] Adopt the SQLx 0.8.6 retry-clock stack (#193)
- Align toolchain with lana-bank at 1.100.0 (#192)

# [obix release v0.18.2](https://github.com/GaloyMoney/obix/releases/tag/0.18.2)



### Bug Fixes

- Ephemeral cache broadcasts an identical row only once; make Concourse test failures visible (#189)

### Miscellaneous Tasks

- Bump es-entity to 0.21.0, job to 0.19.4, sqlx to 0.9 (#190)

# [obix release v0.18.1](https://github.com/GaloyMoney/obix/releases/tag/0.18.1)



### Bug Fixes

- Each subscription rejection advertises only what its method can produce (#188)

# [obix release v0.18.0](https://github.com/GaloyMoney/obix/releases/tag/0.18.0)



### Features

- [**breaking**] Joinable subscriptions — a tip with catch-up lanes (#187)

# [obix release v0.17.0](https://github.com/GaloyMoney/obix/releases/tag/0.17.0)



### Bug Fixes

- Bump rustls to 0.23.46 (#174)

### Features

- Finite keyed subscriptions — FlushOutcome, birth position, dormant scan, KeyRetired (#185)
- [**breaking**] Application-supplied event context on persistent outbox events (#184)

### Miscellaneous Tasks

- Replace im with imbl (#182)
- Update flake inputs (#183)
- Bump the all-dependencies group across 1 directory with 2 updates (#180)

# [obix release v0.16.1](https://github.com/GaloyMoney/obix/releases/tag/0.16.1)



### Miscellaneous Tasks

- Bump es-entity to 0.20.4 and job to 0.19.3 (#181)
- Bump the all-dependencies group across 1 directory with 2 updates (#175)

# [obix release v0.16.0](https://github.com/GaloyMoney/obix/releases/tag/0.16.0)



### Features

- [**breaking**] Adopt job 0.19 lane-banded retry; InboxResult::Fail (#179)

# [obix release v0.15.1](https://github.com/GaloyMoney/obix/releases/tag/0.15.1)



### Features

- Ephemeral events typed by key; listener-side selections (#178)

# [obix release v0.15.0](https://github.com/GaloyMoney/obix/releases/tag/0.15.0)



### Features

- [**breaking**] Ephemeral stream on its own EphemeralOutbox handle (#177)

# [obix release v0.14.4](https://github.com/GaloyMoney/obix/releases/tag/0.14.4)



### Miscellaneous Tasks

- Es-entity 0.20.0, job 0.18.5; bon replaces derive_builder (#176)
- Bump tokio (#171)

# [obix release v0.14.3](https://github.com/GaloyMoney/obix/releases/tag/0.14.3)



### Miscellaneous Tasks

- Bump es-entity to 0.19.0 and job to 0.18.3 (#172)

# [obix release v0.14.2](https://github.com/GaloyMoney/obix/releases/tag/0.14.2)



### Miscellaneous Tasks

- Update job, es-entity, and errlanes (#170)
- Bump syn (#165)

# [obix release v0.14.1](https://github.com/GaloyMoney/obix/releases/tag/0.14.1)



### Refactor

- Es-entity 0.17, job 0.18.1, widen_via_builtin at the box (#169)

# [obix release v0.14.0](https://github.com/GaloyMoney/obix/releases/tag/0.14.0)



### Refactor

- [**breaking**] Full errlanes v2 adoption across obix (#168)

# [obix release v0.13.1](https://github.com/GaloyMoney/obix/releases/tag/0.13.1)



### Miscellaneous Tasks

- Bump es-entity to 0.14.1 and job to 0.16.1 (#163)

# [obix release v0.13.0](https://github.com/GaloyMoney/obix/releases/tag/0.13.0)



### Bug Fixes

- Repair API drift, make fuzz hermetic, add GHA smoke test (#162)

### Miscellaneous Tasks

- [**breaking**] Upgrade to es-entity 0.14.0 and Job 0.16.0 (#161)

# [obix release v0.12.3](https://github.com/GaloyMoney/obix/releases/tag/0.12.3)



### Bug Fixes

- Put the lane before Tables on Subscription

# [obix release v0.12.2](https://github.com/GaloyMoney/obix/releases/tag/0.12.2)



### Bug Fixes

- Add idempotency guard back

# [obix release v0.12.1](https://github.com/GaloyMoney/obix/releases/tag/0.12.1)



### Miscellaneous Tasks

- Cleanup migration

# [obix release v0.12.0](https://github.com/GaloyMoney/obix/releases/tag/0.12.0)



### Bug Fixes

- Catch up at DB speed when the broadcast cursor falls behind committed rows (#157)

### Features

- [**breaking**] Lane-typed delivery — one handler API for both lanes, exact flush position, lane-aware fence, commit lane opt-in (#156)

### Testing

- Publish the insert-lane batch from one source transaction (#159)

# [obix release v0.11.1](https://github.com/GaloyMoney/obix/releases/tag/0.11.1)



### Bug Fixes

- Resolve as_event::<E>() through Arc<PersistentOutboxEvent<P>> (#154)

# [obix release v0.11.0](https://github.com/GaloyMoney/obix/releases/tag/0.11.0)



### Features

- [**breaking**] Commit-ordered delivery as an opt-in second lane (#151)

### Miscellaneous Tasks

- Bump syn from 3.0.4 to 3.0.5 in the all-dependencies group (#152)

# [obix release v0.10.0](https://github.com/GaloyMoney/obix/releases/tag/0.10.0)



### Features

- [**breaking**] Keyed subscribers — per-entity outbox consumers with wake-on-demand (#144)

### Miscellaneous Tasks

- Bump the all-dependencies group across 1 directory with 4 updates (#148)

# [obix release v0.9.1](https://github.com/GaloyMoney/obix/releases/tag/0.9.1)



### Miscellaneous Tasks

- Bump the all-dependencies group across 1 directory with 2 updates (#132)

### Refactor

- Bump es-entity to 0.12.14, use delegate_atomic_operation! macro (#136)

# [obix release v0.9.0](https://github.com/GaloyMoney/obix/releases/tag/0.9.0)



### Miscellaneous Tasks

- [**breaking**] Bump job to 0.13.0 (#133)

# [obix release v0.8.6](https://github.com/GaloyMoney/obix/releases/tag/0.8.6)



### Miscellaneous Tasks

- Bump job to 0.12.0 (#130)

# [obix release v0.8.5](https://github.com/GaloyMoney/obix/releases/tag/0.8.5)



### Bug Fixes

- Restore missing sqlx query cache + stale execution_state_json test query

### Miscellaneous Tasks

- Bump job

### Testing

- Read job checkpoint via the job crate's public API

# [obix release v0.8.4](https://github.com/GaloyMoney/obix/releases/tag/0.8.4)



### Miscellaneous Tasks

- Bump job

# [obix release v0.8.3](https://github.com/GaloyMoney/obix/releases/tag/0.8.3)



### Features

- Persist_after cross-outbox persist ordering (#129)

# [obix release v0.8.2](https://github.com/GaloyMoney/obix/releases/tag/0.8.2)



### Performance

- Stop the catch-up read fetching past the gap it is blocked on (#128)

# [obix release v0.8.1](https://github.com/GaloyMoney/obix/releases/tag/0.8.1)



### Features

- Bump es-entity to 0.12.9 for re-entrant hook registration (#127)

# [obix release v0.8.0](https://github.com/GaloyMoney/obix/releases/tag/0.8.0)



### Features

- [**breaking**] HandlerHandle — checkpoint read-back and caught-up barrier (#126)

### Miscellaneous Tasks

- Bump job to 0.9.1

# [obix release v0.7.2](https://github.com/GaloyMoney/obix/releases/tag/0.7.2)



### Bug Fixes

- Set SQLX_OFFLINE in the dev shell (#119)

### Miscellaneous Tasks

- Bump vendir to galoy-concourse-shared 26b38b4 (#120)
- Add coverage-guided fuzzing for decode_persistent_event (#115)

### Performance

- Age-gated, batch-capped gap fill with DO NOTHING placeholders (#116)

# [obix release v0.7.1](https://github.com/GaloyMoney/obix/releases/tag/0.7.1)



### Documentation

- Add SECURITY.md (#113)

### Features

- Move pg_notify off the commit path (debounced per-process notifier) (#114)

# [obix release v0.7.0](https://github.com/GaloyMoney/obix/releases/tag/0.7.0)



### Bug Fixes

- [**breaking**] Stop trusting pg_notify payloads — notifications are hints, not transport (#107)

### Miscellaneous Tasks

- Bump es-entity 0.12.0, job 0.7.0, serial_test 4.0.1 (#112)

# [obix release v0.6.0](https://github.com/GaloyMoney/obix/releases/tag/0.6.0)



### Features

- [**breaking**] Range-partition persistent_outbox_events by sequence (Stage 1) (#106)

### Miscellaneous Tasks

- Bump rustls-webpki 0.103.9 -> 0.103.13 (#110)
- Pin nix dev postgres to 18 (#109)
- Bump the all-dependencies group across 1 directory with 9 updates (#102)

### Refactor

- Make the partition DDL lock a method on Partitions

# [obix release v0.5.0](https://github.com/GaloyMoney/obix/releases/tag/0.5.0)



### Features

- [**breaking**] Deliver undecodable payloads as errors instead of panicking (#104)

# [obix release v0.4.3](https://github.com/GaloyMoney/obix/releases/tag/0.4.3)



### Performance

- Slim persistent-event NOTIFY payload to sequence only (#101)
- Grace period before proactive gap fill (#100)

# [obix release v0.4.2](https://github.com/GaloyMoney/obix/releases/tag/0.4.2)



### Miscellaneous Tasks

- Bump job to 0.6.35 and es-entity to 0.11.9 (#99)

# [obix release v0.4.1](https://github.com/GaloyMoney/obix/releases/tag/0.4.1)



# [obix release v0.4.0](https://github.com/GaloyMoney/obix/releases/tag/0.4.0)



### Features

- [**breaking**] Collect/flush statement batching, two-stream runner, sealed op guards (#95)
- PostPersistHook — in-tx callbacks on outbox persist (#96)

# [obix release v0.3.3](https://github.com/GaloyMoney/obix/releases/tag/0.3.3)



### Miscellaneous Tasks

- Bump job to 0.6.32 (#91)
- Bump es-entity to 0.11.6 (#90)

# [obix release v0.3.2](https://github.com/GaloyMoney/obix/releases/tag/0.3.2)



### Miscellaneous Tasks

- Bump job to 0.6.31 (#89)
- Bump es-entity to 0.11.5 (#85)

# [obix release v0.3.1](https://github.com/GaloyMoney/obix/releases/tag/0.3.1)



### Features

- Implement AtomicOperation directly on BatchOp and IsolatedOp (#88)

# [obix release v0.3.0](https://github.com/GaloyMoney/obix/releases/tag/0.3.0)



### Features

- [**breaking**] Handler-controlled transaction scoping for event-handler jobs (#86)

# [obix release v0.2.33](https://github.com/GaloyMoney/obix/releases/tag/0.2.33)



### Features

- Add OpCursor for pre-commit reads of op-buffered events (#79)

# [obix release v0.2.32](https://github.com/GaloyMoney/obix/releases/tag/0.2.32)



### Bug Fixes

- Order poller pages in SQL, sort only after gap fill (#82)

# [obix release v0.2.31](https://github.com/GaloyMoney/obix/releases/tag/0.2.31)



### Miscellaneous Tasks

- Bump es-entity to 0.11.2 and job to 0.6.30 (#81)
- Bump es-entity to 0.11.1 (#77)

### Performance

- Replace poller full-table scan with bounded range scan (#78)

# [obix release v0.2.30](https://github.com/GaloyMoney/obix/releases/tag/0.2.30)



### Bug Fixes

- Survive LISTEN connection loss with reconnect + cache resync (#75)

### Miscellaneous Tasks

- Bump the all-dependencies group across 1 directory with 3 updates (#71)
- Bump job to 0.6.28 (#74)

# [obix release v0.2.29](https://github.com/GaloyMoney/obix/releases/tag/0.2.29)



### Bug Fixes

- Bound persistent_outbox_events insert into chunked sub-batches (#73)

### Miscellaneous Tasks

- Bump chrono in the all-dependencies group (#69)
- Bump es-entity to 0.10.40 (#68)
- Bump serial_test in the all-dependencies group (#66)

# [obix release v0.2.28](https://github.com/GaloyMoney/obix/releases/tag/0.2.28)



### Miscellaneous Tasks

- Bump job from 0.6.25 to 0.6.26 (#67)
- Replace docker-compose with nix process-compose for dev deps (#64)
- Bump serde_json in the all-dependencies group (#63)
- Bump tokio from 1.52.1 to 1.52.3 (#59)
- Align dependabot policy with job/es-entity/cala (#61)

# [obix release v0.2.27](https://github.com/GaloyMoney/obix/releases/tag/0.2.27)



### Miscellaneous Tasks

- Bump es-entity to 0.10.36 and job to 0.6.25 (#60)

# [obix release v0.2.26](https://github.com/GaloyMoney/obix/releases/tag/0.2.26)



### Miscellaneous Tasks

- Bump job to 0.6.22 (#55)
- Bump tokio from 1.52.0 to 1.52.1 (#51)
- Bump job / es-entity

# [obix release v0.2.25](https://github.com/GaloyMoney/obix/releases/tag/0.2.25)



### Miscellaneous Tasks

- Bump es-entity to 0.10.34, job to 0.6.19 (#53)

# [obix release v0.2.24](https://github.com/GaloyMoney/obix/releases/tag/0.2.24)



### Bug Fixes

- Clamp skip_too_old threshold to last_broadcast_sequence (#49)

# [obix release v0.2.23](https://github.com/GaloyMoney/obix/releases/tag/0.2.23)



### Bug Fixes

- Proactively fill sequence gaps in cache broadcast path (#44)

### Miscellaneous Tasks

- Bump tokio from 1.51.1 to 1.52.0 (#50)

# [obix release v0.2.22](https://github.com/GaloyMoney/obix/releases/tag/0.2.22)



### Features

- Surface silent failures in cache loop, pg-listener, and listeners (#48)

# [obix release v0.2.21](https://github.com/GaloyMoney/obix/releases/tag/0.2.21)



### Bug Fixes

- Replace cachix with magic-nix-cache-action (#46)

### Miscellaneous Tasks

- Bump job to 0.6.18 (#47)
- Bump job to 0.6.16 (#38)
- Bump quote from 1.0.44 to 1.0.45 (#28)

# [obix release v0.2.20](https://github.com/GaloyMoney/obix/releases/tag/0.2.20)



### Miscellaneous Tasks

- Bump es-entity to 0.10.33 and job to 0.6.14 (#37)

# [obix release v0.2.19](https://github.com/GaloyMoney/obix/releases/tag/0.2.19)



### Miscellaneous Tasks

- Bump es-entity to 0.10.32 and job to 0.6.13 (#36)

# [obix release v0.2.18](https://github.com/GaloyMoney/obix/releases/tag/0.2.18)



### Miscellaneous Tasks

- Bump es-entity to 0.10.30 and job to 0.6.11 (#34)

# [obix release v0.2.17](https://github.com/GaloyMoney/obix/releases/tag/0.2.17)



# [obix release v0.2.15](https://github.com/GaloyMoney/obix/releases/tag/0.2.15)



### Features

- Adopt es-entity per-operation error types (#26)

# [obix release v0.2.14](https://github.com/GaloyMoney/obix/releases/tag/0.2.14)



### Bug Fixes

- Sqlx-prepare

### Features

- Outbox event job (#20)

### Miscellaneous Tasks

- Bump job migration

# [obix release v0.2.13](https://github.com/GaloyMoney/obix/releases/tag/0.2.13)



### Miscellaneous Tasks

- OutboxEvent macro and better test helper (#19)

# [obix release v0.2.12](https://github.com/GaloyMoney/obix/releases/tag/0.2.12)



### Miscellaneous Tasks

- Increase test timeout to 20s

# [obix release v0.2.11](https://github.com/GaloyMoney/obix/releases/tag/0.2.11)


### Miscellaneous Tasks

- Test-utils (#18)
- Bump-flake (#15)

# [obix release v0.2.10](https://github.com/GaloyMoney/obix/releases/tag/0.2.10)


### Refactor

- Rename process -> queue_job (#14)

# [obix release v0.2.9](https://github.com/GaloyMoney/obix/releases/tag/0.2.9)


### Miscellaneous Tasks

- Refactor use artificial_now (#13)

# [obix release v0.2.8](https://github.com/GaloyMoney/obix/releases/tag/0.2.8)


### Miscellaneous Tasks

- Use artificial now time (#12)

# [obix release v0.2.7](https://github.com/GaloyMoney/obix/releases/tag/0.2.7)


### Miscellaneous Tasks

- Bump es-entity (#10)

# [obix release v0.2.6](https://github.com/GaloyMoney/obix/releases/tag/0.2.6)


### Miscellaneous Tasks

- Update job requirement from 0.5 to 0.6 (#9)

# [obix release v0.2.5](https://github.com/GaloyMoney/obix/releases/tag/0.2.5)


### Miscellaneous Tasks

- Bump job

# [obix release v0.2.4](https://github.com/GaloyMoney/obix/releases/tag/0.2.4)


### Miscellaneous Tasks

- Bump job crate (#8)
- Bump flake and uncomment check-code (#6)

# [obix release v0.2.3](https://github.com/GaloyMoney/obix/releases/tag/0.2.3)


### Features

- Persist_and_process inbox fn (#7)

# [obix release v0.2.2](https://github.com/GaloyMoney/obix/releases/tag/0.2.2)


### Bug Fixes

- Make inbox status type creation idempotent (#5)

# [obix release v0.2.1](https://github.com/GaloyMoney/obix/releases/tag/0.2.1)


### Bug Fixes

- Bump job (#4)

# [obix release v0.2.0](https://github.com/GaloyMoney/obix/releases/tag/0.2.0)


### Features

- [**breaking**] Implementation of inbox pattern using job crate (#3)

# [obix release v0.1.6](https://github.com/GaloyMoney/obix/releases/tag/0.1.6)


### Refactor

- Always include tracing_context in events

# [obix release v0.1.5](https://github.com/GaloyMoney/obix/releases/tag/0.1.5)


### Refactor

- Always include tracing_context in events

# [obix release v0.1.4](https://github.com/GaloyMoney/obix/releases/tag/0.1.4)


### Refactor

- Persist_ephemeral_events accepts PgPool

# [obix release v0.1.3](https://github.com/GaloyMoney/obix/releases/tag/0.1.3)


### Documentation

- Update README
- Add README.md

# [obix release v0.1.2](https://github.com/GaloyMoney/obix/releases/tag/0.1.2)
