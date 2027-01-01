/*
 * Copyright 2019 Maksim Zheravin
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package exchange.core2.tests.util;

import com.google.common.collect.Lists;
import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.BalanceAdjustmentType;
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.L2MarketData;
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.api.*;
import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.api.binary.BinaryDataCommand;
import exchange.core2.core.common.api.reports.*;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.config.*;
import exchange.core2.core.pipeline.OrderCommandFrame;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.hamcrest.core.Is;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Consumer;
import java.util.function.ObjLongConsumer;
import java.util.function.Supplier;
import java.util.stream.IntStream;
import java.util.stream.LongStream;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class ExchangeTestContainer implements AutoCloseable {

    private static final Logger log = LoggerFactory.getLogger(ExchangeTestContainer.class);

    private final ExchangeCore exchangeCore;

    private final ExchangeApi api;

    private final ThreadFactory threadFactory;

    private AtomicLong uniqueIdCounterLong = new AtomicLong();
    private AtomicInteger uniqueIdCounterInt = new AtomicInteger();

    private ObjLongConsumer<OrderCommand> consumer = (cmd, seq) -> {
    };

    // benchmarkMtpsEncoded: the encoded orders of the last list
    private List<ApiCommand> encodedBenchmarkSource;
    private long[] encodedBenchmark;

    public static final Consumer<OrderCommand> CHECK_SUCCESS = cmd -> assertEquals(CommandResultCode.SUCCESS, cmd.resultCode);

    public static String timeBasedExchangeId() {
        return String.format("%012X", System.currentTimeMillis());
    }

    public static ExchangeTestContainer create(final PerformanceConfiguration perfCfg) {
        return new ExchangeTestContainer(perfCfg,
                InitialStateConfiguration.CLEAN_TEST,
                SerializationConfiguration.DEFAULT);
    }

    public static ExchangeTestContainer create(final PerformanceConfiguration perfCfg,
                                               final InitialStateConfiguration initStateCfg,
                                               final SerializationConfiguration serializationCfg) {
        return new ExchangeTestContainer(perfCfg, initStateCfg, serializationCfg);
    }

    public static TestDataFutures prepareTestDataAsync(TestDataParameters parameters, int seed) {

        final CompletableFuture<List<CoreSymbolSpecification>> coreSymbolSpecificationsFuture = CompletableFuture.supplyAsync(
                () -> ExchangeTestContainer.generateRandomSymbols(parameters.numSymbols, parameters.currenciesAllowed, parameters.allowedSymbolTypes));

        if (parameters.currenciesAllowed.size() <= Long.SIZE) {
            final CompletableFuture<UserCurrencyAccountsGenerator.CompactUserAccounts> compactUsersFuture = CompletableFuture.supplyAsync(
                    () -> UserCurrencyAccountsGenerator.generateUsersCompact(parameters.numAccounts, parameters.currenciesAllowed));

            final CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> genResultFuture = coreSymbolSpecificationsFuture.thenCombineAsync(
                    compactUsersFuture,
                    (css, ua) -> TestOrdersGenerator.generateMultipleSymbols(
                            TestOrdersGeneratorConfig.builder()
                                    .coreSymbolSpecifications(css)
                                    .totalTransactionsNumber(parameters.totalTransactionsNumber)
                                    .compactUsersAccounts(ua)
                                    .targetOrderBookOrdersTotal(parameters.targetOrderBookOrdersTotal)
                                    .seed(seed)
                                    .preFillMode(parameters.preFillMode)
                                    .avalancheIOC(parameters.avalancheIOC)
                                    .uniformSymbols(parameters.uniformSymbols)
                                    .build()));

            return TestDataFutures.builder()
                    .coreSymbolSpecifications(coreSymbolSpecificationsFuture)
                    .compactUsersAccounts(compactUsersFuture)
                    .genResult(genResultFuture)
                    .build();
        }

        final CompletableFuture<List<BitSet>> usersAccountsFuture = CompletableFuture.supplyAsync(
                () -> UserCurrencyAccountsGenerator.generateUsers(parameters.numAccounts, parameters.currenciesAllowed));

        final CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> genResultFuture = coreSymbolSpecificationsFuture.thenCombineAsync(
                usersAccountsFuture,
                (css, ua) -> TestOrdersGenerator.generateMultipleSymbols(
                        TestOrdersGeneratorConfig.builder()
                                .coreSymbolSpecifications(css)
                                .totalTransactionsNumber(parameters.totalTransactionsNumber)
                                .usersAccounts(ua)
                                .targetOrderBookOrdersTotal(parameters.targetOrderBookOrdersTotal)
                                .seed(seed)
                                .preFillMode(parameters.preFillMode)
                                .avalancheIOC(parameters.avalancheIOC)
                                .uniformSymbols(parameters.uniformSymbols)
                                .build()));

        return TestDataFutures.builder()
                .coreSymbolSpecifications(coreSymbolSpecificationsFuture)
                .usersAccounts(usersAccountsFuture)
                .genResult(genResultFuture)
                .build();
    }

    public static class TestDataFutures {
        final CompletableFuture<List<CoreSymbolSpecification>> coreSymbolSpecifications;
        final CompletableFuture<List<BitSet>> usersAccounts;
        final CompletableFuture<UserCurrencyAccountsGenerator.CompactUserAccounts> compactUsersAccounts;
        private CompletableFuture<List<BitSet>> expandedUsersAccounts;
        final CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> genResult;

        TestDataFutures(
                CompletableFuture<List<CoreSymbolSpecification>> coreSymbolSpecifications,
                CompletableFuture<List<BitSet>> usersAccounts,
                CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> genResult) {
            this(coreSymbolSpecifications, usersAccounts, null, genResult);
        }

        TestDataFutures(
                CompletableFuture<List<CoreSymbolSpecification>> coreSymbolSpecifications,
                CompletableFuture<List<BitSet>> usersAccounts,
                CompletableFuture<UserCurrencyAccountsGenerator.CompactUserAccounts> compactUsersAccounts,
                CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> genResult) {
            this.coreSymbolSpecifications = coreSymbolSpecifications;
            this.usersAccounts = usersAccounts;
            this.compactUsersAccounts = compactUsersAccounts;
            this.genResult = genResult;
        }

        public static ExchangeTestContainer.TestDataFutures.TestDataFuturesBuilder builder() {
            return new ExchangeTestContainer.TestDataFutures.TestDataFuturesBuilder();
        }

        public CompletableFuture<List<CoreSymbolSpecification>> getCoreSymbolSpecifications() {
            return this.coreSymbolSpecifications;
        }

        public synchronized CompletableFuture<List<BitSet>> getUsersAccounts() {
            if (this.usersAccounts != null || this.compactUsersAccounts == null) {
                return this.usersAccounts;
            }
            if (expandedUsersAccounts == null) {
                expandedUsersAccounts = compactUsersAccounts.thenApply(UserCurrencyAccountsGenerator.CompactUserAccounts::toBitSetList);
            }
            return expandedUsersAccounts;
        }

        public CompletableFuture<UserCurrencyAccountsGenerator.CompactUserAccounts> getCompactUsersAccounts() {
            return this.compactUsersAccounts;
        }

        public CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> getGenResult() {
            return this.genResult;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            return o instanceof TestDataFutures other
                    && other.canEqual(this)
                    && Objects.equals(this.getCoreSymbolSpecifications(), other.getCoreSymbolSpecifications())
                    && Objects.equals(this.usersAccounts, other.usersAccounts)
                    && Objects.equals(this.compactUsersAccounts, other.compactUsersAccounts)
                    && Objects.equals(this.getGenResult(), other.getGenResult());
        }

        protected boolean canEqual(Object other) {
            return other instanceof ExchangeTestContainer.TestDataFutures;
        }

        @Override
        public int hashCode() {
            final int prime = 59;
            int result = 1;
            var coreSymbolSpecifications = this.getCoreSymbolSpecifications();
            result = result * prime + (coreSymbolSpecifications == null ? 43 : coreSymbolSpecifications.hashCode());
            result = result * prime + (this.usersAccounts == null ? 43 : this.usersAccounts.hashCode());
            result = result * prime + (this.compactUsersAccounts == null ? 43 : this.compactUsersAccounts.hashCode());
            var genResult = this.getGenResult();
            result = result * prime + (genResult == null ? 43 : genResult.hashCode());
            return result;
        }

        @Override
        public String toString() {
            return "ExchangeTestContainer.TestDataFutures(coreSymbolSpecifications=" + this.getCoreSymbolSpecifications()
                    + ", usersAccounts=" + this.usersAccounts
                    + ", compactUsersAccounts=" + this.compactUsersAccounts
                    + ", genResult=" + this.getGenResult() + ")";
        }

        public static class TestDataFuturesBuilder {
            private CompletableFuture<List<CoreSymbolSpecification>> coreSymbolSpecifications;
            private CompletableFuture<List<BitSet>> usersAccounts;
            private CompletableFuture<UserCurrencyAccountsGenerator.CompactUserAccounts> compactUsersAccounts;
            private CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> genResult;

            TestDataFuturesBuilder() {
            }

            public ExchangeTestContainer.TestDataFutures.TestDataFuturesBuilder coreSymbolSpecifications(CompletableFuture<List<CoreSymbolSpecification>> coreSymbolSpecifications) {
                this.coreSymbolSpecifications = coreSymbolSpecifications;
                return this;
            }

            public ExchangeTestContainer.TestDataFutures.TestDataFuturesBuilder usersAccounts(CompletableFuture<List<BitSet>> usersAccounts) {
                this.usersAccounts = usersAccounts;
                return this;
            }

            public ExchangeTestContainer.TestDataFutures.TestDataFuturesBuilder compactUsersAccounts(CompletableFuture<UserCurrencyAccountsGenerator.CompactUserAccounts> compactUsersAccounts) {
                this.compactUsersAccounts = compactUsersAccounts;
                return this;
            }

            public ExchangeTestContainer.TestDataFutures.TestDataFuturesBuilder genResult(CompletableFuture<TestOrdersGenerator.MultiSymbolGenResult> genResult) {
                this.genResult = genResult;
                return this;
            }

            public ExchangeTestContainer.TestDataFutures build() {
                return new ExchangeTestContainer.TestDataFutures(
                        this.coreSymbolSpecifications, this.usersAccounts, this.compactUsersAccounts, this.genResult);
            }

            @Override
            public String toString() {
                return "ExchangeTestContainer.TestDataFutures.TestDataFuturesBuilder(coreSymbolSpecifications=" + this.coreSymbolSpecifications
                        + ", usersAccounts=" + this.usersAccounts
                        + ", compactUsersAccounts=" + this.compactUsersAccounts
                        + ", genResult=" + this.genResult + ")";
            }
        }
    }

    private ExchangeTestContainer(final PerformanceConfiguration perfCfg,
                                  final InitialStateConfiguration initStateCfg,
                                  final SerializationConfiguration serializationCfg) {

        //log.debug("CREATING exchange container");

        this.threadFactory = perfCfg.getThreadFactory();

        final ExchangeConfiguration exchangeConfiguration = ExchangeConfiguration.defaultBuilder()
                .initStateCfg(initStateCfg)
                .performanceCfg(perfCfg)
                .reportsQueriesCfg(ReportsQueriesConfiguration.createStandardConfig())
                .ordersProcessingCfg(OrdersProcessingConfiguration.DEFAULT)
                .loggingCfg(LoggingConfiguration.DEFAULT)
                .serializationCfg(serializationCfg)
                .build();

        this.exchangeCore = ExchangeCore.builder()
                .resultsConsumer((cmd, seq) -> consumer.accept(cmd, seq))
                .exchangeConfiguration(exchangeConfiguration)
                .build();

        //log.debug("STARTING exchange container");
        this.exchangeCore.startup();

        //log.debug("STARTED exchange container");
        this.api = this.exchangeCore.getApi();
    }

    public void initBasicSymbols() {

        addSymbol(TestConstants.SYMBOLSPEC_EUR_USD);
        addSymbol(TestConstants.SYMBOLSPEC_ETH_XBT);
    }

    public void initFeeSymbols() {
        addSymbol(TestConstants.SYMBOLSPECFEE_XBT_LTC);
        addSymbol(TestConstants.SYMBOLSPECFEE_USD_JPY);
    }

    public void initBasicUsers() {
        initBasicUser(TestConstants.UID_1);
        initBasicUser(TestConstants.UID_2);
        initBasicUser(TestConstants.UID_3);
        initBasicUser(TestConstants.UID_4);
    }

    public void initFeeUsers() {
        initFeeUser(TestConstants.UID_1);
        initFeeUser(TestConstants.UID_2);
        initFeeUser(TestConstants.UID_3);
        initFeeUser(TestConstants.UID_4);
    }

    public void initBasicUser(UUID uid) {
        assertThat(api.submitCommandAsync(ApiAddUser.builder().uid(uid).build()).join(), Is.is(CommandResultCode.SUCCESS));
        assertThat(api.submitCommandAsync(ApiAdjustUserBalance.builder().uid(uid).transactionId(1L).amount(10_000_00L).currency(TestConstants.CURRENECY_USD).build()).join(), Is.is(CommandResultCode.SUCCESS));
        assertThat(api.submitCommandAsync(ApiAdjustUserBalance.builder().uid(uid).transactionId(2L).amount(1_0000_0000L).currency(TestConstants.CURRENECY_XBT).build()).join(), Is.is(CommandResultCode.SUCCESS));
        assertThat(api.submitCommandAsync(ApiAdjustUserBalance.builder().uid(uid).transactionId(3L).amount(1_0000_0000L).currency(TestConstants.CURRENECY_ETH).build()).join(), Is.is(CommandResultCode.SUCCESS));
    }

    public void initFeeUser(UUID uid) {
        assertThat(api.submitCommandAsync(ApiAddUser.builder().uid(uid).build()).join(), Is.is(CommandResultCode.SUCCESS));
        assertThat(api.submitCommandAsync(ApiAdjustUserBalance.builder().uid(uid).transactionId(1L).amount(10_000_00L).currency(TestConstants.CURRENECY_USD).build()).join(), Is.is(CommandResultCode.SUCCESS));
        assertThat(api.submitCommandAsync(ApiAdjustUserBalance.builder().uid(uid).transactionId(2L).amount(10_000_000L).currency(TestConstants.CURRENECY_JPY).build()).join(), Is.is(CommandResultCode.SUCCESS));
        assertThat(api.submitCommandAsync(ApiAdjustUserBalance.builder().uid(uid).transactionId(3L).amount(1_0000_0000L).currency(TestConstants.CURRENECY_XBT).build()).join(), Is.is(CommandResultCode.SUCCESS));
        assertThat(api.submitCommandAsync(ApiAdjustUserBalance.builder().uid(uid).transactionId(4L).amount(1000_0000_0000L).currency(TestConstants.CURRENECY_LTC).build()).join(), Is.is(CommandResultCode.SUCCESS));
    }

    public void createUserWithMoney(UUID uid, int currency, long amount) {
        final List<ApiCommand> cmds = new ArrayList<>();
        cmds.add(ApiAddUser.builder().uid(uid).build());
        cmds.add(ApiAdjustUserBalance.builder().uid(uid).transactionId(getRandomTransactionId()).amount(amount).currency(currency).build());
        api.submitCommandsSync(cmds);
    }

    public void addMoneyToUser(UUID uid, int currency, long amount) {
        final List<ApiCommand> cmds = new ArrayList<>();
        cmds.add(ApiAdjustUserBalance.builder().uid(uid).transactionId(getRandomTransactionId()).amount(amount).currency(currency).build());
        api.submitCommandsSync(cmds);
    }


    public void addSymbol(final CoreSymbolSpecification symbol) {
        sendBinaryDataCommandSync(new BatchAddSymbolsCommand(symbol), 5000);
    }

    public void addSymbols(final List<CoreSymbolSpecification> symbols) {
        // split by chunks
        Lists.partition(symbols, 10000).forEach(partition -> sendBinaryDataCommandSync(new BatchAddSymbolsCommand(partition), 5000));
    }

    public void sendBinaryDataCommandSync(final BinaryDataCommand data, final int timeOutMs) {
        final Future<CommandResultCode> future = api.submitBinaryDataAsync(data);
        try {
            assertThat(future.get(timeOutMs, TimeUnit.MILLISECONDS), Is.is(CommandResultCode.SUCCESS));
        } catch (final InterruptedException | ExecutionException | TimeoutException ex) {
            log.error("Failed sending binary data command", ex);
            throw new RuntimeException(ex);
        }
    }

    private int getRandomTransferId() {
        return uniqueIdCounterInt.incrementAndGet();
    }

    private long getRandomTransactionId() {
        return uniqueIdCounterLong.incrementAndGet();
    }

    public final void userAccountsInit(List<BitSet> userCurrencies) {

        // calculate max amount can transfer to each account so that it is not possible to get long overflow
        final IntLongHashMap accountsNumPerCurrency = new IntLongHashMap();
        for (int i = 0, n = userCurrencies.size(); i < n; i++) {
            final BitSet accounts = userCurrencies.get(i);
            for (int currency = accounts.nextSetBit(0); currency >= 0; currency = accounts.nextSetBit(currency + 1)) {
                accountsNumPerCurrency.addToValue(currency, 1);
            }
        }
        final IntLongHashMap amountPerAccount = new IntLongHashMap();
        accountsNumPerCurrency.forEachKeyValue((currency, numAcc) -> amountPerAccount.put(currency, Long.MAX_VALUE / (numAcc + 1)));

        createUserAccountsRegular(userCurrencies, amountPerAccount);
    }

    public final void userAccountsInit(final UserCurrencyAccountsGenerator.CompactUserAccounts userCurrencies) {
        final int[] currencyCodes = userCurrencies.getSortedCurrencyCodes();
        final long[] masks = userCurrencies.getUserMasks();
        final int numCurrencies = currencyCodes.length;
        final long[] accountsNumPerCurrency = new long[numCurrencies];
        for (int i = 0; i < masks.length; i++) {
            long m = masks[i];
            while (m != 0L) {
                final int bit = Long.numberOfTrailingZeros(m);
                accountsNumPerCurrency[bit]++;
                m &= m - 1L;
            }
        }
        final long[] amountPerCurrency = new long[numCurrencies];
        for (int i = 0; i < numCurrencies; i++) {
            if (accountsNumPerCurrency[i] > 0) {
                amountPerCurrency[i] = Long.MAX_VALUE / (accountsNumPerCurrency[i] + 1);
            }
        }

        final int numUsers = masks.length - 1;
        for (int uid = 1; uid <= numUsers; uid++) {
            final long uidHi = TestConstants.uidHiOf(uid);
            final long uidLo = TestConstants.uidLoOf(uid);
            api.createUser(0, 0L, 0L, uidHi, uidLo);
            long m = masks[uid];
            while (m != 0L) {
                final int bit = Long.numberOfTrailingZeros(m);
                api.balanceAdjustment(
                        0, 0L, 0L,
                        uidHi, uidLo,
                        getRandomTransactionId(),
                        currencyCodes[bit],
                        amountPerCurrency[bit],
                        BalanceAdjustmentType.ADJUSTMENT);
                m &= m - 1L;
            }
        }

        api.submitCommandAsync(ApiNop.builder().build()).join();
    }


    private void createUserAccountsRegular(List<BitSet> userCurrencies, IntLongHashMap amountPerAccount) {
        final int numUsers = userCurrencies.size() - 1;

        for (int uid = 1; uid <= numUsers; uid++) {
            final long uidHi = TestConstants.uidHiOf(uid);
            final long uidLo = TestConstants.uidLoOf(uid);
            api.createUser(0, 0L, 0L, uidHi, uidLo);
            final BitSet accounts = userCurrencies.get(uid);
            for (int currency = accounts.nextSetBit(0); currency >= 0; currency = accounts.nextSetBit(currency + 1)) {
                api.balanceAdjustment(
                        0, 0L, 0L,
                        uidHi, uidLo,
                        getRandomTransactionId(),
                        currency,
                        amountPerAccount.get(currency),
                        BalanceAdjustmentType.ADJUSTMENT);
            }
        }

        api.submitCommandAsync(ApiNop.builder().build()).join();
    }

    public void usersInit(int numUsers, Set<Integer> currencies) {

        LongStream.rangeClosed(1, numUsers)
                .forEach(n -> {
                    final UUID uid = TestConstants.uidOf(n);
                    api.submitCommand(ApiAddUser.builder().uid(uid).build());
                    long transactionId = 1L;
                    for (int currency : currencies) {
                        api.submitCommand(ApiAdjustUserBalance.builder()
                                .uid(uid)
                                .transactionId(transactionId++)
                                .amount(10_0000_0000L)
                                .currency(currency).build());
                    }
                });

        api.submitCommandAsync(ApiNop.builder().build()).join();
    }

    public void resetExchangeCore() {
        final CommandResultCode res = api.submitCommandAsync(ApiReset.builder().build()).join();
        assertThat(res, Is.is(CommandResultCode.SUCCESS));
    }

    public void submitCommandSync(ApiCommand apiCommand, CommandResultCode expectedResultCode) {
        assertThat(api.submitCommandAsync(apiCommand).join(), Is.is(expectedResultCode));
    }

    public void submitCommandSync(ApiCommand apiCommand, Consumer<OrderCommand> validator) {
        validator.accept(api.submitCommandAsyncFullResponse(apiCommand).join());
    }

    public L2MarketData requestCurrentOrderBook(final int symbol) {
        return api.requestOrderBookAsync(symbol, -1).join();
    }

    // todo rename
    public void validateUserState(UUID uid, Consumer<SingleUserReportResult> resultValidator) throws InterruptedException, ExecutionException {
        resultValidator.accept(getUserProfile(uid));
    }

    public SingleUserReportResult getUserProfile(UUID clientId) throws InterruptedException, ExecutionException {
        return api.processReport(new SingleUserReportQuery(clientId), getRandomTransferId()).get();
    }

    public TotalCurrencyBalanceReportResult totalBalanceReport() {
        final TotalCurrencyBalanceReportResult res = api.processReport(new TotalCurrencyBalanceReportQuery(), getRandomTransferId()).join();
        final IntLongHashMap openInterestLong = res.getOpenInterestLong();
        final IntLongHashMap openInterestShort = res.getOpenInterestShort();
        final IntLongHashMap openInterestDiff = new IntLongHashMap(openInterestLong);
        openInterestShort.forEachKeyValue((k, v) -> openInterestDiff.addToValue(k, -v));
        if (openInterestDiff.anySatisfy(vol -> vol != 0)) {
            throw new IllegalStateException("Open Interest balance check failed");
        }

        return res;
    }

    public int requestStateHash() throws InterruptedException, ExecutionException {
        return api.processReport(new StateHashReportQuery(), getRandomTransferId()).get().getStateHash();
    }

    public static List<CoreSymbolSpecification> generateRandomSymbols(final int num,
                                                                      final Collection<Integer> currenciesAllowed,
                                                                      final AllowedSymbolTypes allowedSymbolTypes) {
        final Random random = new Random(1L);

        final Supplier<SymbolType> symbolTypeSupplier;

        switch (allowedSymbolTypes) {
            case FUTURES_CONTRACT:
                symbolTypeSupplier = () -> SymbolType.FUTURES_CONTRACT;
                break;

            case CURRENCY_EXCHANGE_PAIR:
                symbolTypeSupplier = () -> SymbolType.CURRENCY_EXCHANGE_PAIR;
                break;

            case BOTH:
            default:
                symbolTypeSupplier = () -> random.nextBoolean() ? SymbolType.FUTURES_CONTRACT : SymbolType.CURRENCY_EXCHANGE_PAIR;
                break;
        }

        final List<Integer> currencies = new ArrayList<>(currenciesAllowed);
        final List<CoreSymbolSpecification> result = new ArrayList<>();
        for (int i = 0; i < num; ) {
            int baseCurrency = currencies.get(random.nextInt(currencies.size()));
            int quoteCurrency = currencies.get(random.nextInt(currencies.size()));
            if (baseCurrency != quoteCurrency) {
                final SymbolType type = symbolTypeSupplier.get();
                final long makerFee = random.nextInt(1000);
                final long takerFee = makerFee + random.nextInt(500);
                final CoreSymbolSpecification symbol = CoreSymbolSpecification.builder()
                        .symbolId(TestConstants.SYMBOL_AUTOGENERATED_RANGE_START + i)
                        .type(type)
                        .baseCurrency(baseCurrency) // TODO for futures can be any value
                        .quoteCurrency(quoteCurrency)
                        .baseScaleK(100)
                        .quoteScaleK(10)
                        .takerFee(takerFee)
                        .makerFee(makerFee) // TODO margins for futures?
                        .build();

                result.add(symbol);

                //log.debug("{}", symbol);
                i++;
            }
        }
        return result;
    }

    public void loadSymbolsUsersAndPrefillOrders(TestDataFutures testDataFutures) {

        // load symbols
        final List<CoreSymbolSpecification> coreSymbolSpecifications = testDataFutures.coreSymbolSpecifications.join();
        log.info("Loading {} symbols...", coreSymbolSpecifications.size());
        try (ExecutionTime ignore = new ExecutionTime(t -> log.debug("Loaded all symbols in {}", t))) {
            addSymbols(coreSymbolSpecifications);
        }

        // create accounts and deposit initial funds
        if (testDataFutures.compactUsersAccounts != null) {
            final UserCurrencyAccountsGenerator.CompactUserAccounts userAccounts = testDataFutures.compactUsersAccounts.join();
            log.info("Loading {} users having {} accounts...", userAccounts.numUsers(), userAccounts.totalAccounts());
            try (ExecutionTime ignore = new ExecutionTime(t -> log.debug("Loaded all users in {}", t))) {
                userAccountsInit(userAccounts);
            }
        } else {
            final List<BitSet> userAccounts = testDataFutures.usersAccounts.join();
            log.info("Loading {} users having {} accounts...", userAccounts.size() - 1, userAccounts.stream().mapToInt(BitSet::cardinality).sum());
            try (ExecutionTime ignore = new ExecutionTime(t -> log.debug("Loaded all users in {}", t))) {
                userAccountsInit(userAccounts);
            }
        }

        final List<ApiCommand> apiCommandsFill = testDataFutures.genResult.join().getApiCommandsFill().join();
        log.info("Order books pre-fill with {} orders...", apiCommandsFill.size());
        try (ExecutionTime ignore = new ExecutionTime(t -> log.debug("Order books pre-fill completed in {}", t))) {
            getApi().submitCommandsSync(apiCommandsFill);
        }

        assertTrue(totalBalanceReport().isGlobalBalancesAllZero());
    }

    public void loadSymbolsUsersAndPrefillOrdersNoLog(TestDataFutures testDataFutures) {

        // load symbols
        addSymbols(testDataFutures.coreSymbolSpecifications.join());

        // create accounts and deposit initial funds
        if (testDataFutures.compactUsersAccounts != null) {
            userAccountsInit(testDataFutures.compactUsersAccounts.join());
        } else {
            userAccountsInit(testDataFutures.usersAccounts.join());
        }

        getApi().submitCommandsSync(testDataFutures.genResult.join().getApiCommandsFill().join());
    }


    /**
     * Run test using threads factory.
     * This is needed for correct cpu pinning.
     *
     * @param test - test lambda
     * @param <V>  return parameter type
     * @return result from test lambda
     */
    public <V> V executeTestingThread(final Callable<V> test) {
        try (ExecutorService executor = Executors.newSingleThreadExecutor(threadFactory)) {
            return executor.submit(test).get();
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw new RuntimeException(ex);
        } catch (ExecutionException ex) {
            throw new RuntimeException(ex);
        }
    }

    /**
     * Converts a measured run to millions of commands per second.
     *
     * @param commands     number of commands processed
     * @param elapsedNanos elapsed time from {@link System#nanoTime()}
     * @return throughput, millions of commands per second
     * @throws IllegalStateException if the elapsed time is not positive, so that no infinite or negative reading
     *                               can enter an average
     */
    static float toMtps(final long commands, final long elapsedNanos) {
        if (elapsedNanos <= 0) {
            throw new IllegalStateException("Cannot compute throughput of " + commands + " commands over "
                    + elapsedNanos + " ns: the measured duration must be positive");
        }
        // commands per 1000 ns is millions of commands per second
        return (float) (commands * 1000.0 / elapsedNanos);
    }

    public float executeTestingThreadPerfMtps(final Callable<Integer> test) {
        return executeTestingThread(() -> {
            final long tStart = System.nanoTime();
            final int numMessages = test.call();
            return toMtps(numMessages, System.nanoTime() - tStart);
        });
    }

    public float benchmarkMtps(final List<ApiCommand> apiCommandsBenchmark) {
        final long tStart = System.nanoTime();
        getApi().submitCommandsSync(apiCommandsBenchmark);
        return toMtps(apiCommandsBenchmark.size(), System.nanoTime() - tStart);
    }

    /**
     * Submits all commands but the last as encoded orders, {@code batch} per {@link ExchangeApi#submitEncodedOrders}
     * call, and the last one as an object to wait for all of them. The orders are encoded before the measurement, once
     * for the same list.
     *
     * @param apiCommandsBenchmark benchmark commands
     * @param batch                orders per call
     * @return throughput, millions of commands per second
     */
    public float benchmarkMtpsEncoded(final List<ApiCommand> apiCommandsBenchmark, final int batch) {
        final int orders = apiCommandsBenchmark.size() - 1;
        if (encodedBenchmarkSource != apiCommandsBenchmark) {
            encodedBenchmark = ExchangeApi.encodeOrders(apiCommandsBenchmark.subList(0, orders));
            encodedBenchmarkSource = apiCommandsBenchmark;
            log.info("Orders are submitted encoded, {} per call", batch);
        }
        final long[] encoded = encodedBenchmark;
        final ExchangeApi exchangeApi = getApi();
        final long tStart = System.nanoTime();
        for (int i = 0; i < orders; i += batch) {
            exchangeApi.submitEncodedOrders(encoded, i * OrderCommandFrame.PAYLOAD_LONGS, Math.min(batch, orders - i));
        }
        exchangeApi.submitCommandAsync(apiCommandsBenchmark.getLast()).join();
        return toMtps(apiCommandsBenchmark.size(), System.nanoTime() - tStart);
    }

    @Override
    public void close() {
        exchangeCore.shutdown(3000, TimeUnit.MILLISECONDS);
    }

    public enum AllowedSymbolTypes {
        FUTURES_CONTRACT,
        CURRENCY_EXCHANGE_PAIR,
        BOTH
    }

    public ExchangeApi getApi() {
        return this.api;
    }

    public ThreadFactory getThreadFactory() {
        return this.threadFactory;
    }

    public void setConsumer(ObjLongConsumer<OrderCommand> consumer) {
        this.consumer = consumer;
    }
}
