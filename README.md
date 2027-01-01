# exchange-core
[![][central img]][central] [![][javadoc img]][javadoc] [![][ci img]][ci] [![][license img]][license]

Exchange-core is an **open source market exchange core** based on
[LMAX Disruptor](https://github.com/LMAX-Exchange/disruptor) or [Revelator](https://github.com/exchange-core/revelator),
[exchange collections](https://github.com/exchange-core/collections),
[Eclipse Collections](https://www.eclipse.org/collections/) (ex. Goldman Sachs GS Collections),
[Real Logic Agrona](https://github.com/real-logic/agrona),
[OpenHFT Chronicle-Wire](https://github.com/OpenHFT/Chronicle-Wire),
[LZ4 Java](https://github.com/yawkat/lz4-java),
and [Adaptive Radix Trees](https://db.in.tum.de/~leis/papers/ART.pdf).

Exchange-core includes:
- orders matching engine
- risk control and accounting module
- disk journaling and snapshots module
- trading, admin and reports API

Applications embed exchange-core through its Java API and provide their own web UI if needed.

## Quick start

### Installation

Java 25 or newer. Add [exchange-core 0.6.0](https://central.sonatype.com/artifact/exchange.core2/exchange-core/0.6.0) to your application's `pom.xml`:

```xml
<dependency>
    <groupId>exchange.core2</groupId>
    <artifactId>exchange-core</artifactId>
    <version>0.6.0</version>
</dependency>
```

Run the application with `--enable-native-access=ALL-UNNAMED` for thread affinity. The test JVM options in
[pom.xml](pom.xml) (surefire `argLine`) are a reference for the module flags.

To run the [release example](https://github.com/exchange-core/exchange-core/blob/exchange-core-0.6.0/src/test/java/exchange/core2/tests/examples/ITCoreExample.java),
check out the `exchange-core-0.6.0` tag and run, with JDK 25 or newer and Maven 3.6.3 or newer:

```sh
mvn -Pit "-Dtest=ITCoreExample#sampleTest" test
```

The example matches a sell order for 0.10 BTC at 154 LTC/BTC and prints `LTC fees collected: 26000` in
`target/surefire-reports/exchange.core2.tests.examples.ITCoreExample-output.txt`.

0.6.0 is not a drop-in update from 0.5.3 (Java 8, `long` user and order IDs): see the [release notes](RELEASE_NOTES.md).
To use `master` as a dependency, run `mvn install` and take the `-SNAPSHOT` version from its `pom.xml`.

[Usage examples](#usage-examples) · [Snapshots and recovery](#snapshots-and-recovery) · [Release notes](RELEASE_NOTES.md) · [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md)

## Performance

Designed for high scalability and pauseless 24/7 operation under high-load conditions and providing low-latency responses:
- 3M users having 10M accounts in total
- 100K order books (symbols) having 4M pending orders in total
- less than 1ms worst wire-to-wire target latency for 1M+ operations per second throughput
- 150ns per matching for large market orders

Measured on an AWS `m8azn.3xlarge` instance (AMD EPYC 9R05, 12 cores up to 5 GHz, no low-latency tuning) with the
`balanced` profile (`PerformanceConfiguration.balancedPerformanceBuilder()`), the Revelator pipeline and one publishing
thread (`-Dexchange.pipeline=REVELATOR -Dexchange.publisherThreads=ONE`), exchange-core master 5177aea (December 2026)
on Oracle JDK 26:
- **21.8M operations per second with p99 under 1ms** on three order books (the lower of the two middle JVMs of six, they
  hold from 21.1M to 22.5M).
- The median latency is about 0.4µs up to 5M, 0.6µs at 10M and 9µs at 20M:

|rate|50.0%|90.0%|95.0%|99.0%|99.9%|99.99%|worst|
|----|-----|-----|-----|-----|-----|------|-----|
|   1M|0.38µs|0.49µs|0.54µs|0.72µs|5.4µs|37µs|124µs|
|   3M|0.36µs|0.49µs|0.62µs|0.99µs|6.5µs|29µs|45µs|
|   5M|0.38µs|0.68µs|0.83µs|1.55µs|7.1µs|37µs|51µs|
|  10M|0.57µs|1.47µs|1.74µs|4.0µs|9.0µs|51µs|61µs|
|  15M|1.58µs|2.7µs|3.3µs|19.7µs|221µs|238µs|242µs|
|  20M|9.0µs|14.6µs|177µs|469µs|502µs|506µs|510µs|
|  21M|10.6µs|401µs|578µs|610µs|618µs|618µs|623µs|
|21.8M|754µs|819µs|831µs|860µs|868µs|881µs|881µs|

![Latency percentiles against the offered load, balanced profile, Revelator, AWS m8azn.3xlarge](docs/perf/aws-m8azn-balanced-latency.png)

Each bar is one offered load, from the 1st percentile at the bottom to the slowest message at the top. The dark marks are
p50, p90, p99, p99.9 and so on. Bars that reach the top continue above 1ms.

Benchmark configuration (`PerfLatency#testLatencyBalanced`):
- One risk engine, three matching engine shards, command groups of up to 512 commands or 5µs.
- Three order books of equal load, one per matching engine shard, margin trading.
- 3,000,000 inbound messages per rate are distributed as follows: 13% GTC orders, 1.8% IOC orders, 7% cancel commands, 7% reduce commands, 71% move commands. About 2% of all messages are triggering one or more trades.
- 1,000 active user accounts.
- A prefill target of 1,000 limit orders, shared equally by the three order books.
- Every order has its own arrival time, at a constant interval (46ns~2µs depending on target throughput). The
  publishing thread sends all orders that have arrived by now encoded in one call, at most 32
  (`ExchangeApi.submitEncodedOrders`): single orders at low rates, batches when it is behind.
- Latency results are only for risk processing and orders matching. Other stuff like network interface latency, IPC, journaling is not included.
- BBO prices are not changing significantly throughout the test. No avalanche orders.
- No coordinated omission effect for latency benchmark. Any processing delay affects measurements for next following messages.
- GC is triggered prior/after running every benchmark cycle (3,000,000 messages).
- Busy-spin waiting. The five pipeline threads and the publishing thread are pinned to the six cores of one L3 domain
  (`-Daffinity.reserved=fc0`). The median depends on that.
- Ubuntu 22.04, kernel 6.8, no CPU isolation, 1 kHz timer tick. Oracle JDK 26.0.2.1, G1 with a 24 GB heap.
- The table and the chart are of the JVM that holds 21.8M, in 0.1M steps. The limit is the last rate before p99 passes 1ms
  at two rates in a row; above it the queue grows and latency goes to milliseconds.
- A single rate below the limit can pass 1ms too: two or three times in a sweep of 210 rates everything stops for 2ms, at
  any load. It is not GC, probably the virtual machine. From about 12M such a stop delays more than 1% of the 3,000,000
  messages.

### Threads and cores

![Which threads may share a core: thread layouts and maximum rates on a Xeon Gold 6244](docs/perf/xeon-6244-thread-layouts.png)

One socket of a two-socket server, the Revelator pipeline and one publishing thread; the other JVM threads run on the second
socket. The presets pin threads to the reserved CPUs from the highest number down, most layouts with pairs need a
`threadFactory` of your own.

## Features
- HFT optimized. Priority is a limit-order-move operation mean latency (currently ~0.5µs). Cancel operation takes ~0.7µs, placing new order ~1.0µs;
- In-memory working state for accounting data and order books.
- Event-sourcing - disk journaling and journal replay support, state snapshots (serialization) and restore operations, LZ4 compression.
- Lock-free and contention-free orders matching and risk control algorithms.
- No floating-point arithmetic, no loss of significance is possible.
- Matching engine and risk control operations are atomic and deterministic.
- Pipelined multi-core processing: each CPU core is responsible for certain processing stage, user accounts shard, or symbol order books shard.
  The pipeline runs on LMAX Disruptor by default. `PerformanceConfiguration` `pipelineType(PipelineType.REVELATOR)` or
  `-Dexchange.pipeline=REVELATOR` selects the Revelator one. When only one thread submits commands at a time (a gateway
  thread or a feed), `publisherThreads(PublisherThreads.ONE)` or `-Dexchange.publisherThreads=ONE` drops the publication
  lock of `REVELATOR` and `DISRUPTOR_SINGLE`.
- Spot trading and futures margin trading.
- Maker/taker fees (defined in quote currency units).
- Two order books implementations: simple implementation ("Naive") and performance implementation ("Direct").
- Order types: Immediate-or-Cancel (`IOC`), Good-till-Cancel (`GTC`), Good-till-Time (`GTC` with `expireAt`), Fill-or-Kill (`FOK`), Fill-or-Kill Budget (`FOK_BUDGET`), Immediate-or-Cancel Budget (`IOC_BUDGET`).
- Testing - unit-tests, integration tests, stress tests, integrity/consistency tests.
- Low GC pressure, objects pooling, single ring-buffer.
- Thread affinity via `collections-affinity` on Linux and Windows. The latency and throughput presets pin processing threads in pipeline order using `-Daffinity.reserved=<hex mask>` or the Linux isolated CPU list. Enable native access with `--enable-native-access=ALL-UNNAMED`.
- User suspend/resume operation (reduces memory consumption).
- Core reports API (user balances, open interest).

## Usage examples

These examples use the 0.6.0 API. See [ITCoreExample.java](src/test/java/exchange/core2/tests/examples/ITCoreExample.java) for the complete test.

Create and start empty exchange core:
```java
// simple async events handler
SimpleEventsProcessor eventsProcessor = new SimpleEventsProcessor(new IEventsHandler() {
    @Override
    public void tradeEvent(TradeEvent tradeEvent) {
        System.out.println("Trade event: " + tradeEvent);
    }

    @Override
    public void reduceEvent(ReduceEvent reduceEvent) {
        System.out.println("Reduce event: " + reduceEvent);
    }

    @Override
    public void rejectEvent(RejectEvent rejectEvent) {
        System.out.println("Reject event: " + rejectEvent);
    }

    @Override
    public void commandResult(ApiCommandResult commandResult) {
        System.out.println("Command result: " + commandResult);
    }

    @Override
    public void orderBook(OrderBook orderBook) {
        System.out.println("OrderBook event: " + orderBook);
    }
});

// default exchange configuration
ExchangeConfiguration conf = ExchangeConfiguration.defaultBuilder().build();

// build exchange core
ExchangeCore exchangeCore = ExchangeCore.builder()
        .resultsConsumer(eventsProcessor)
        .exchangeConfiguration(conf)
        .build();

// start up processing threads
exchangeCore.startup();

// get exchange API for publishing commands
ExchangeApi api = exchangeCore.getApi();
```

By default, risk checks verify and reserve the required funds for spot orders and check available margin for futures orders.
`NO_RISK_PROCESSING` skips these checks on order placement after validating the user and symbol.
Keep a risk engine configured for user management and post-match accounting.

Create new symbol:
```java
// currency code constants
final int currencyCodeXbt = 11;
final int currencyCodeLtc = 15;

// symbol constants
final int symbolXbtLtc = 241;

// create symbol specification and publish it
CoreSymbolSpecification symbolSpecXbtLtc = CoreSymbolSpecification.builder()
        .symbolId(symbolXbtLtc)         // symbol id
        .type(SymbolType.CURRENCY_EXCHANGE_PAIR)
        .baseCurrency(currencyCodeXbt)    // base = satoshi (1E-8)
        .quoteCurrency(currencyCodeLtc)   // quote = litoshi (1E-8)
        .baseScaleK(1_000_000L) // 1 lot = 1M satoshi (0.01 BTC)
        .quoteScaleK(10_000L)   // 1 price step = 10K litoshi
        .takerFee(1900L)        // taker fee 1900 litoshi per 1 lot
        .makerFee(700L)         // maker fee 700 litoshi per 1 lot
        .build();

Future<CommandResultCode> future = api.submitBinaryDataAsync(new BatchAddSymbolsCommand(symbolSpecXbtLtc));
```

For spot symbols, `baseScaleK` is the lot size in base currency units. For `FUTURES_CONTRACT`, order size is a contract count,
and `marginBuy` and `marginSell` specify margin per contract in the contract currency (`quoteCurrency`).

A symbol can be removed once its order book is empty and no user holds a position in it. Until then the command
returns `SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_ORDERS` or `SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_POSITIONS`:
```java
Future<CommandResultCode> removed = api.submitBinaryDataAsync(new RemoveSymbolCommand(symbolXbtLtc));
```

Create new users. A user is identified by a `java.util.UUID`; any version works (random v4, time-ordered v7).
```java
UUID user1 = UUID.fromString("0f8fad5b-d9cb-469f-a165-70867728950e");
UUID user2 = UUID.fromString("7c9e6679-7425-40de-944b-e07fc1f90ae7");

// create first user
future = api.submitCommandAsync(ApiAddUser.builder()
        .uid(user1)
        .build());

// create second user
future = api.submitCommandAsync(ApiAddUser.builder()
        .uid(user2)
        .build());
```

Check the deposit result before reading the balance or using the funds.
```java
// first user deposits 20 LTC
future = api.submitCommandAsync(ApiAdjustUserBalance.builder()
        .uid(user1)
        .currency(currencyCodeLtc)
        .amount(2_000_000_000L)
        .transactionId(1L)
        .build());
CommandResultCode depositResult = future.get();
if (depositResult != CommandResultCode.SUCCESS) {
    throw new IllegalStateException("Deposit failed: " + depositResult);
}

// second user deposits 0.10 BTC
future = api.submitCommandAsync(ApiAdjustUserBalance.builder()
        .uid(user2)
        .currency(currencyCodeXbt)
        .amount(10_000_000L)
        .transactionId(2L)
        .build());
```

Both order books support five order types.

- `GTC` fills at the limit price or better and keeps any unfilled quantity on the book. Set `price` in price steps per lot.
- `IOC` fills immediately up to the available quantity at the limit price or better and cancels the remainder.
- `FOK` fills the entire quantity immediately at the limit price or better, or rejects all of it without trading.
- `FOK_BUDGET` fills the entire quantity immediately or rejects it. Set `price` to the maximum total cost for a buy or
  the minimum total proceeds for a sell, before fees. The matcher compares this limit to the sum of `fillPrice * fillSize`.
  For spot buys, set `reservePrice` to the same limit.
- `IOC_BUDGET` takes `price` and `reservePrice` as `FOK_BUDGET` does and reads them as an average limit of `price / size`
  per lot: at most for a buy, at least for a sell. It fills immediately in price-time order as far as the filled lots keep
  that average, and rejects the rest. If the whole quantity fits, the result is the same as for `FOK_BUDGET`.

With self-trade protection `CANCEL_NEWEST`, a `FOK` or `FOK_BUDGET` order is rejected if it would reach the user's own
resting order before its whole quantity is filled. An `IOC_BUDGET` order, like an `IOC` order, fills up to the user's own
resting order and rejects the rest.

A `GTC` order can expire: set `expireAt` to an exchange time, in nanoseconds since the Unix epoch (0, the default, means
never). The core gives every command its exchange time before journaling, from `PerformanceConfiguration.epochNanoClock`.
`expireAt` on another order type, or not later than the time of the placing command, is rejected with
`INVALID_EXPIRE_TIME`. The order is valid while the exchange time is earlier than `expireAt`. After that the matching
engine cancels it when matching reaches it (an `EXPIRE` event, `IEventsHandler.expireEvent`; the owner's hold is
released) or when its owner moves it (result `MATCHING_ORDER_EXPIRED`). Until then it stays in the book and in L2 data,
and its owner can still cancel or reduce it. FOK checks do not count expired orders.

```java
// the client picks order ids; any UUID works.
// A duplicate id is checked only when a GTC order is about to rest, after matching:
// a second GTC with a resting order's id can still trade, only the unfilled remainder is rejected
// (nothing is rejected if it fills completely). Resending an order is therefore not idempotent.
UUID order1 = UUID.randomUUID();
UUID order2 = UUID.randomUUID();

// first user places Good-till-Cancel Bid order
// assuming the BTCLTC exchange rate of 154 LTC for 1 BTC
// bid price for 1 lot (0.01BTC) is 1.54 LTC => 1_5400_0000 litoshi => 10K * 15_400 (in price steps)
future = api.submitCommandAsync(ApiPlaceOrder.builder()
        .uid(user1)
        .orderId(order1)
        .price(15_400L)
        .reservePrice(15_600L) // can move bid order up to the 1.56 LTC, without replacing it
        .size(12L) // order size is 12 lots
        .action(OrderAction.BID)
        .orderType(OrderType.GTC) // Good-till-Cancel
        .symbol(symbolXbtLtc)
        .build());

// second user places Immediate-or-Cancel Ask (Sell) order
// the worst rate to sell at is 152.5 LTC for 1 BTC
future = api.submitCommandAsync(ApiPlaceOrder.builder()
        .uid(user2)
        .orderId(order2)
        .price(15_250L)
        .size(10L) // order size is 10 lots
        .action(OrderAction.ASK)
        .orderType(OrderType.IOC) // Immediate-or-Cancel
        .symbol(symbolXbtLtc)
        .build());
```

Check the `CommandResultCode` returned by `submitCommandAsync` for command failures, and handle unfilled quantities reported through `IEventsHandler.rejectEvent`.
The core logs unhandled processing exceptions and initiates shutdown.

Request order book:
```java
Future<L2MarketData> orderBook = api.requestOrderBookAsync(symbolXbtLtc, 10);
```

Move or cancel a GTC order:
```java
// first user moves remaining order to price 1.53 LTC
future = api.submitCommandAsync(ApiMoveOrder.builder()
        .uid(user1)
        .orderId(order1)
        .newPrice(15_300L)
        .symbol(symbolXbtLtc)
        .build());
        
// first user cancel remaining order
future = api.submitCommandAsync(ApiCancelOrder.builder()
        .uid(user1)
        .orderId(order1)
        .symbol(symbolXbtLtc)
        .build());
```

Query user balances and open orders. After a successful report, read the account map by currency ID.
```java
SingleUserReportResult report = api.processReport(new SingleUserReportQuery(user1), 0).get();
if (report.getQueryExecutionStatus() == SingleUserReportResult.QueryExecutionStatus.OK) {
    long ltcBalance = report.getAccounts().get(currencyCodeLtc);
    System.out.println("Available LTC balance in litoshi: " + ltcBalance);
}
```

Check system balance:
```java
// check fees collected
Future<TotalCurrencyBalanceReportResult> totalsReport = api.processReport(new TotalCurrencyBalanceReportQuery(), 0);
System.out.println("LTC fees collected: " + totalsReport.get().getFees().get(currencyCodeLtc));
```

## Snapshots and recovery

With `SerializationConfiguration.DISK_JOURNALING`, schedule snapshots in your application.
Submit `ApiPersistState.builder().dumpId(snapshotId).build()` with a unique, nonzero ID and check for `CommandResultCode.SUCCESS`.
When `dumpId` is omitted (zero), the exchange generates a unique nonzero ID, starting after the highest ID found in the exchange's snapshot files, journal partitions and main log, and writes the chosen ID back to the `ApiPersistState` instance before publishing the command. If that metadata cannot be read completely, automatic generation fails with a clear error; an explicit nonzero `dumpId` still works.

The journal writes batches to disk. A command result can arrive while the command is still in the journal buffer,
so an abrupt stop can lose buffered commands, including commands that returned `SUCCESS`. A normal
`ExchangeCore.shutdown()` flushes the pending journal buffer. If the file channel accepts only part of a batch,
the journal writes the remaining bytes before starting another file. A write that returns zero or throws an
I/O error stops journaling. Recover from disk before resuming trading.

To recover, use the same exchange ID and storage directory. Set `initStateCfg` to
`InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, snapshotId, baseSeq)` to restore that snapshot and replay its journal.
For `baseSeq`, use `journalSeq` from the `RE` entry for that snapshot in `<exchangeId>.eca`.
For older entries that only have `seq`, add the previous run's configured base sequence (zero on a clean start) to `seq`.

Alternatively, `InitialStateConfiguration.lastKnownStateFromJournal(exchangeId)` discovers the latest complete snapshot and its base sequence automatically and replays that snapshot's journal.
A snapshot is complete only when every configured risk engine and matching engine has stored its part: all snapshot files and main-log entries exist for the configured instances.
Incomplete snapshots are skipped. Complete snapshots are ranked by the `journalSeq` of their `RE` entries in `<exchangeId>.eca`, not by snapshot ID, because IDs only need to be unique and nonzero; if the log cannot establish which snapshot is latest, recovery fails with a clear error. The chosen snapshot's base sequence comes from its `RE` entry; a snapshot whose `RE` entry has no `journalSeq` fails with a clear error instead of guessing.
Automatic recovery also fails clearly when no complete snapshot exists or when the main log is missing. A damaged last line in the main log (for example, a line cut by a crash) is ignored.

To rebuild the state as of an earlier time, set `journalTimestampNs` on the configuration to that exchange time and
use `SerializationConfiguration.DISK_SNAPSHOT_ONLY`. Commands up to and including that time are replayed. Building
`ExchangeCore` fails if journaling is enabled with such a limit, because new commands would be journaled after records that were not
replayed.
Select the snapshot explicitly, and make sure it was taken at or before that time, or replay from the beginning.
Automatic snapshot discovery does not look at snapshot time, so building `ExchangeCore` also fails if it is combined with such a limit.

Keep a complete snapshot and its journal partitions together. Replay stops at a missing partition, and
corrupted files can prevent startup. Verify balances and open orders before resuming trading, and test
recovery on a copy of the data before changing engine versions.

## Testing

- `mvn test` runs unit tests and Cucumber scenarios. Cucumber HTML reports are in `target/cucumber`.
- `mvn -Pit test` runs the integration suite. Dedicated stress tests and benchmarks run separately.
- Select a stress test or benchmark explicitly with `-Dtest`.
  - `mvn "-Dtest=ITExchangeCoreIntegrationStressBasic" test`
  - `mvn "-Dtest=PerfLatency#testLatencyMargin" test`
  - `mvn "-Dtest=PerfThroughput#testThroughputMargin" test`
  - `mvn "-Dtest=PerfHiccups#testHiccupMargin" test`
  - `mvn "-Dtest=PerfPersistence#testPersistenceMargin" test`

## TODOs
- market data feeds (full order log, L2 market data, BBO, trades)
- clearing and settlement
- reporting
- clustering
- FIX and REST API gateways
- cryptocurrency payment gateway
- more tests and benchmarks
- NUMA-aware and CPU layout custom configuration

## Contributing
See [CONTRIBUTING.md](CONTRIBUTING.md) for local checks and pull request guidance.

## Support
- [Discussion group in Telegram (t.me/exchangecoretalks)](https://t.me/exchangecoretalks)
- [News channel in Telegram (t.me/exchangecore)](https://t.me/exchangecore)

[central]:https://central.sonatype.com/artifact/exchange.core2/exchange-core
[central img]:https://img.shields.io/maven-central/v/exchange.core2/exchange-core
[javadoc]:https://javadoc.io/doc/exchange.core2/exchange-core
[javadoc img]:https://javadoc.io/badge2/exchange.core2/exchange-core/javadoc.svg
[ci]:https://github.com/exchange-core/exchange-core/actions/workflows/verify.yml
[ci img]:https://github.com/exchange-core/exchange-core/actions/workflows/verify.yml/badge.svg?branch=master
[license]:LICENSE.txt
[license img]:https://img.shields.io/badge/License-Apache%202-blue.svg
