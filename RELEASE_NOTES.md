# Release notes

## 0.6.0 (2026-12-07)

The first release since 0.5.3 (June 2020). It runs on Java 25, identifies users and orders by UUID, matches all
five order types plus good-till-time orders, takes per-order fees, can stop self-trades, and can process commands on
[Revelator](https://github.com/exchange-core/revelator) instead of LMAX Disruptor. It is not a drop-in update from
0.5.3: see the breaking changes.

### Breaking changes

- **Java 25 or newer** to build and to run (0.5.3: Java 8). Thread affinity needs
  `--enable-native-access=ALL-UNNAMED`; the test JVM options in [pom.xml](pom.xml) (surefire `argLine`) are a
  reference for the module flags.
- **Users and orders are `java.util.UUID`**, not `long`: `uid` and `orderId` in the API commands, events and
  reports. Any UUID version works. The client picks order IDs. A duplicate ID is checked only after matching, when
  the unfilled part of a `GTC` order is about to rest: a second `GTC` with the ID of a resting order can still trade, and
  only its remainder is rejected (nothing is rejected if it fills completely). Repeating a UUID therefore does not make
  order placement idempotent.
- **The core sets the command time**: every command gets an exchange time, nanoseconds since the Unix epoch, before
  journaling, from `PerformanceConfiguration.epochNanoClock`. `ExchangeApi` no longer sets wall-clock or caller
  time. Replayed commands keep their journaled time.
- **Journals and snapshots of 0.5.3 cannot be read**: the records carry 16-byte order IDs, per-order fees and
  timestamps now. Start 0.6.0 from a clean state or move the state through your own export.
- **SLF4J 2**: `slf4j-api` is 2.0. An SLF4J 1.7 binding (for example logback 1.2) is not picked up: use an SLF4J 2
  provider such as logback 1.3 or newer.
- **Other dependencies**: [collections](https://github.com/exchange-core/collections) 0.9.0 and
  `collections-affinity` 0.7.0 replace the hash maps of Eclipse Collections in the hot paths and OpenHFT Affinity;
  Lombok is gone.

### New features

- **Order types**: `FOK` (fill-or-kill with a price limit) and `IOC_BUDGET` (an average price limit of
  `price / size` per lot) are matched by both order books, next to `GTC`, `IOC` and `FOK_BUDGET`.
- **Good-till-time orders**: a `GTC` order with `expireAt` is cancelled when matching reaches it after that time
  (`IEventsHandler.expireEvent`, a default method) or when its owner moves it.
- **Per-order maker and taker fees**: `ApiPlaceOrder` `orderMakerFee` / `orderTakerFee` override the symbol fees
  (`-1`, the default, uses the symbol fee). Trade events report the fees.
- **Self-trade protection**: `OrdersProcessingConfiguration.SelfTradeProtectionMode.CANCEL_NEWEST` cancels a taker
  that would match the user's own resting order.
- **Remove a symbol**: `RemoveSymbolCommand`, once its order book is empty and no user holds a position in it.
- **Revelator pipeline** (experimental): fixed-size command frames, command grouping inline on the publisher and dense
  columns per stage. LMAX Disruptor (`PipelineType.DISRUPTOR`) stays the default; select Revelator with
  `pipelineType(PipelineType.REVELATOR)` of the `PerformanceConfiguration` builders or `-Dexchange.pipeline=REVELATOR`.
  A journal written on one pipeline replays on the other. With disk journaling Revelator is slower than Disruptor in
  this release.
- **Thread affinity** through `collections-affinity` on Linux and Windows: the latency and throughput presets pin the
  processing threads in pipeline order (`-Daffinity.reserved=<hex mask>` or the Linux isolated CPU list).
- **Order book updates**: `PerformanceConfiguration` `sendL2ForEveryCmd` and `l2RefreshDepth`.
- `InitialStateConfiguration` `throwIfSnapshotNotFound`.

### Fixes

- Futures margin: free margin is kept across the positions of a user (#172), margin trading fixes (#151); signed
  overflow checks for negative prices.
- Journal: replay no longer takes a read error for the end of the file and closes the journal on every exit;
  journaling resumes after a recovery; shutdown no longer flushes a journal that was never opened.
- An off-heap memory leak (#160). Report and order book responses no longer stay reachable from the ring until it
  wraps.
- `SingleUserReportResult` with `uid` 0 (#133), user suspend and resume (#102).
- L2 market data honors the equality contract.

### Performance

- Risk engine and order books on [collections](https://github.com/exchange-core/collections) hashtables: user
  profiles, fees, the order index of the direct order book, user balances in a flat array (-27% state per user in the
  Medium benchmark), a single margin position outside the per-user map.

### Build

- Published through the Central Portal. CI on GitHub Actions (`mvn verify`, `mvn -Pit test`), Dependabot for Maven
  and GitHub Actions.
