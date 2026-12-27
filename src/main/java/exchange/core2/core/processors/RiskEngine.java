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
package exchange.core2.core.processors;

import exchange.core2.collections.hashtable.IntLongHashtable;
import exchange.core2.collections.objpool.ObjectsPool;
import exchange.core2.core.common.*;
import exchange.core2.core.common.api.binary.BatchAddAccountsCommand;
import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.api.binary.BinaryDataCommand;
import exchange.core2.core.common.api.binary.RemoveSymbolCommand;
import exchange.core2.core.common.api.reports.ReportQuery;
import exchange.core2.core.common.api.reports.ReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.LoggingConfiguration;
import exchange.core2.core.common.config.OrdersProcessingConfiguration;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.core.processors.journaling.ISerializationProcessor;
import exchange.core2.core.utils.CoreArithmeticUtils;
import exchange.core2.core.utils.SerializationUtils;
import exchange.core2.core.utils.UnsafeUtils;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesMarshallable;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Objects;
import java.util.Optional;

/**
 * Stateful risk engine
 */
public final class RiskEngine implements WriteBytesMarshallable {

    private static final Logger log = LoggerFactory.getLogger(RiskEngine.class);

    public static final ISerializationProcessor.SerializedModuleType MODULE_RE =
            ISerializationProcessor.SerializedModuleType.RISK_ENGINE;

    // state
    private final SymbolSpecificationProvider symbolSpecificationProvider;
    private final UserProfileService userProfileService;
    private final BinaryCommandsProcessor binaryCommandsProcessor;
    private final IntObjectHashMap<LastPriceCacheRecord> lastPriceCache;
    private final IntLongHashtable fees;
    private final IntLongHashMap adjustments;
    private final IntLongHashMap suspends;
    private final ObjectsPool objectsPool;

    // removal accepted by R1; its specification goes in R2 if the matching engine has removed the order book
    private boolean symbolRemovalPending;
    private int pendingRemovalSymbol;

    // sharding by uid (inline primitive fields: zero indirection / zero invokeinterface on hot path)
    private final int shardId;
    private final long shardMask;
    private final boolean pow2Shards;
    private final long uidLo64;
    private final long uidMaxOffset64;

    private final String exchangeId; // TODO validate
    private final Path folder;

    private final boolean cfgIgnoreRiskProcessing;
    private final boolean cfgMarginTradingEnabled;
    private final int cfgL2RefreshDepth;

    private final ISerializationProcessor serializationProcessor;

    private final boolean logDebug;

    public RiskEngine(final int shardId,
                      final long numShards,
                      final ISerializationProcessor serializationProcessor,
                      final SharedPool sharedPool,
                      final ExchangeConfiguration exchangeConfiguration) {

        final int numShardsInt = Sharding.validateCount(numShards);

        final InitialStateConfiguration initStateCfg = exchangeConfiguration.getInitStateCfg();

        this.exchangeId = initStateCfg.getExchangeId();
        this.folder = Paths.get(DiskSerializationProcessorConfiguration.DEFAULT_FOLDER);

        this.shardId = shardId;
        this.shardMask = numShards - 1;
        this.pow2Shards = Integer.bitCount(numShardsInt) == 1;
        this.uidLo64 = Sharding.uidLo64(shardId, numShardsInt);
        this.uidMaxOffset64 = Sharding.uidMaxOffset64(shardId, numShardsInt);
        this.serializationProcessor = serializationProcessor;

        // initialize object pools // TODO move to perf config
        final HashMap<Integer, Integer> objectsPoolConfig = new HashMap<>();
        objectsPoolConfig.put(ObjectsPool.SYMBOL_POSITION_RECORD, 1024 * 256);
        this.objectsPool = new ObjectsPool(objectsPoolConfig);

        this.logDebug = exchangeConfiguration.getLoggingCfg().getLoggingLevels().contains(LoggingConfiguration.LoggingLevel.LOGGING_RISK_DEBUG);

        if (ISerializationProcessor.canLoadFromSnapshot(serializationProcessor, initStateCfg, shardId, MODULE_RE)) {

            // TODO refactor, change to creator (simpler init)`
            final State state = serializationProcessor.loadData(
                    initStateCfg.getSnapshotId(),
                    MODULE_RE,
                    shardId,
                    bytesIn -> {
                        if (shardId != bytesIn.readInt()) {
                            throw new IllegalStateException("wrong shardId");
                        }
                        if (shardMask != bytesIn.readLong()) {
                            throw new IllegalStateException("wrong shardMask");
                        }
                        final SymbolSpecificationProvider symbolSpecificationProvider = new SymbolSpecificationProvider(bytesIn);
                        final UserProfileService userProfileService = new UserProfileService(bytesIn);
                        final BinaryCommandsProcessor binaryCommandsProcessor = new BinaryCommandsProcessor(
                                this::handleBinaryMessage,
                                this::handleReportQuery,
                                sharedPool,
                                exchangeConfiguration.getReportsQueriesCfg(),
                                bytesIn,
                                shardId);
                        final IntObjectHashMap<LastPriceCacheRecord> lastPriceCache = SerializationUtils.readIntHashMap(bytesIn, LastPriceCacheRecord::new);
                        final IntLongHashtable fees = SerializationUtils.readIntLongHashtable(bytesIn);
                        final IntLongHashMap adjustments = SerializationUtils.readIntLongHashMap(bytesIn);
                        final IntLongHashMap suspends = SerializationUtils.readIntLongHashMap(bytesIn);

                        return new State(
                                symbolSpecificationProvider,
                                userProfileService,
                                binaryCommandsProcessor,
                                lastPriceCache,
                                fees,
                                adjustments,
                                suspends);
                    });

            this.symbolSpecificationProvider = state.symbolSpecificationProvider();
            this.userProfileService = state.userProfileService();
            this.binaryCommandsProcessor = state.binaryCommandsProcessor();
            this.lastPriceCache = state.lastPriceCache();
            this.fees = state.fees();
            this.adjustments = state.adjustments();
            this.suspends = state.suspends();

        } else {
            this.symbolSpecificationProvider = new SymbolSpecificationProvider();
            this.userProfileService = new UserProfileService();
            this.binaryCommandsProcessor = new BinaryCommandsProcessor(
                    this::handleBinaryMessage,
                    this::handleReportQuery,
                    sharedPool,
                    exchangeConfiguration.getReportsQueriesCfg(),
                    shardId);
            this.lastPriceCache = new IntObjectHashMap<>();
            this.fees = new IntLongHashtable();
            this.adjustments = new IntLongHashMap();
            this.suspends = new IntLongHashMap();
        }

        final OrdersProcessingConfiguration ordersProcCfg = exchangeConfiguration.getOrdersProcessingCfg();
        this.cfgIgnoreRiskProcessing = ordersProcCfg.getRiskProcessingMode() == OrdersProcessingConfiguration.RiskProcessingMode.NO_RISK_PROCESSING;
        this.cfgMarginTradingEnabled = ordersProcCfg.getMarginTradingMode() == OrdersProcessingConfiguration.MarginTradingMode.MARGIN_TRADING_ENABLED;
        this.cfgL2RefreshDepth = exchangeConfiguration.getPerformanceCfg().getL2RefreshDepth();
    }

    public static class LastPriceCacheRecord implements BytesMarshallable, StateHash {
        public long askPrice = Long.MAX_VALUE;
        public long bidPrice = 0L;

        public LastPriceCacheRecord() {
        }

        public LastPriceCacheRecord(long askPrice, long bidPrice) {
            this.askPrice = askPrice;
            this.bidPrice = bidPrice;
        }

        public LastPriceCacheRecord(BytesIn bytes) {
            this.askPrice = bytes.readLong();
            this.bidPrice = bytes.readLong();
        }

        @Override
        public void writeMarshallable(BytesOut bytes) {
            bytes.writeLong(askPrice);
            bytes.writeLong(bidPrice);
        }

        public LastPriceCacheRecord averagingRecord() {
            LastPriceCacheRecord average = new LastPriceCacheRecord();
            average.askPrice = (this.askPrice + this.bidPrice) >> 1;
            average.bidPrice = average.askPrice;
            return average;
        }

        public static LastPriceCacheRecord dummy = new LastPriceCacheRecord(42, 42);

        @Override
        public int stateHash() {
            return Objects.hash(askPrice, bidPrice);
        }

        @Override
        public String toString() {
            return "RiskEngine.LastPriceCacheRecord(askPrice=" + this.askPrice + ", bidPrice=" + this.bidPrice + ")";
        }
    }


    /**
     * Pre-process command handler
     * 1. MOVE/CANCEL commands ignored, for specific uid marked as valid for matching engine
     * 2. PLACE ORDER checked with risk ending for specific uid
     * 3. ADD USER, BALANCE_ADJUSTMENT processed for specific uid, not valid for matching engine
     * 4. BINARY_DATA commands processed by all risk shards; shard 0 marks them valid for matching engine
     * 5. RESET commands processed for any uid
     *
     * @param cmd - command
     * @param seq - command sequence
     * @return true if caller should publish sequence even if batch was not processed yet
     */
    public boolean preProcessCommand(final long seq, final OrderCommand cmd) {
        switch (cmd.command) {
            case MOVE_ORDER:
            case CANCEL_ORDER:
            case REDUCE_ORDER:
            case ORDER_BOOK_REQUEST:
                return false;

            case PLACE_ORDER:
                if (uidForThisHandler(cmd.uidHi, cmd.uidLo)) {
                    cmd.resultCode = placeOrderRiskCheck(cmd);
                }
                return false;

            case ADD_USER:
                if (uidForThisHandler(cmd.uidHi, cmd.uidLo)) {
                    cmd.resultCode = userProfileService.addEmptyUserProfile(cmd.uidHi, cmd.uidLo)
                            ? CommandResultCode.SUCCESS
                            : CommandResultCode.USER_MGMT_USER_ALREADY_EXISTS;
                }
                return false;

            case BALANCE_ADJUSTMENT:
                if (uidForThisHandler(cmd.uidHi, cmd.uidLo)) {
                    cmd.resultCode = adjustBalance(
                            cmd.uidHi, cmd.uidLo, cmd.symbol, cmd.price, cmd.orderIdLo, BalanceAdjustmentType.of(cmd.orderType.getCode()),
                            (cmd.serviceFlags & OrderCommand.LEGACY_WITHDRAWAL_REPLAY) == 0);
                }
                return false;

            case SUSPEND_USER:
                if (uidForThisHandler(cmd.uidHi, cmd.uidLo)) {
                    cmd.resultCode = userProfileService.suspendUserProfile(cmd.uidHi, cmd.uidLo);
                }
                return false;
            case RESUME_USER:
                if (uidForThisHandler(cmd.uidHi, cmd.uidLo)) {
                    cmd.resultCode = userProfileService.resumeUserProfile(cmd.uidHi, cmd.uidLo);
                }
                return false;
            case REMOVE_USER:
                if (uidForThisHandler(cmd.uidHi, cmd.uidLo)) {
                    cmd.resultCode = userProfileService.removeUserProfile(cmd.uidHi, cmd.uidLo);
                }
                return false;

            case BINARY_DATA_COMMAND:
            case BINARY_DATA_QUERY:
                binaryCommandsProcessor.acceptBinaryFrame(cmd); // ignore return result, because it should be set by MatchingEngineRouter
                if (shardId == 0) {
                    // keeps a rejection set by any shard
                    UnsafeUtils.setResultVolatile(cmd, true, CommandResultCode.VALID_FOR_MATCHING_ENGINE,
                            CommandResultCode.SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_POSITIONS);
                }
                return false;

            case RESET:
                reset();
                if (shardId == 0) {
                    cmd.resultCode = CommandResultCode.SUCCESS;
                }
                return false;

            case PERSIST_STATE_MATCHING:
                if (shardId == 0) {
                    cmd.resultCode = CommandResultCode.VALID_FOR_MATCHING_ENGINE;
                }
                return true;// true = publish sequence before finishing processing whole batch

            case PERSIST_STATE_RISK:
                final boolean isSuccess = serializationProcessor.storeData(
                        cmd.orderIdLo,
                        seq,
                        cmd.timestamp,
                        MODULE_RE,
                        shardId,
                        this);
                UnsafeUtils.setResultVolatile(cmd, isSuccess, CommandResultCode.SUCCESS, CommandResultCode.STATE_PERSIST_RISK_ENGINE_FAILED);
                return false;
        }
        return false;
    }


    private CommandResultCode adjustBalance(long uidHi, long uidLo, int currency, long amountDiff, long fundingTransactionId,
                                            BalanceAdjustmentType adjustmentType, boolean checkMargin) {
        if (checkMargin && cfgMarginTradingEnabled && amountDiff < 0) {
            final UserProfile profile = userProfileService.getUserProfile(uidHi, uidLo);
            if (profile != null && fundingTransactionId > profile.adjustmentsCounter) {
                final long balance = profile.getAccountBalance(currency);
                final long lockedMargin = calculateLockedMargin(profile, currency);
                if (lockedMargin > 0 && (balance < lockedMargin || amountDiff < lockedMargin - balance)) {
                    return CommandResultCode.RISK_NSF;
                }
            }
        }

        final CommandResultCode res = userProfileService.balanceAdjustment(uidHi, uidLo, currency, amountDiff, fundingTransactionId);
        if (res == CommandResultCode.SUCCESS) {
            switch (adjustmentType) {
                case ADJUSTMENT: // adjust total adjustments amount
                    adjustments.addToValue(currency, -amountDiff);
                    break;

                case SUSPEND: // adjust total suspends amount
                    suspends.addToValue(currency, -amountDiff);
                    break;
            }
        }
        return res;
    }

    private CommandResultCode handleBinaryMessage(final BinaryDataCommand message, final OrderCommand cmd) {

        if (message instanceof BatchAddSymbolsCommand) {

            final IntObjectHashMap<CoreSymbolSpecification> symbols = ((BatchAddSymbolsCommand) message).getSymbols();
            symbols.forEach(spec -> {
                if (spec.type == SymbolType.CURRENCY_EXCHANGE_PAIR || cfgMarginTradingEnabled) {
                    symbolSpecificationProvider.addSymbol(spec);
                } else {
                    log.warn("Margin symbols are not allowed: {}", spec);
                }
            });

        } else if (message instanceof BatchAddAccountsCommand) {

            ((BatchAddAccountsCommand) message).getUsers().forEach((uid, accounts) -> {
                final long uidHi = uid.getMostSignificantBits();
                final long uidLo = uid.getLeastSignificantBits();
                if (userProfileService.addEmptyUserProfile(uidHi, uidLo)) {
                    accounts.forEachKeyValue((cur, bal) ->
                            adjustBalance(uidHi, uidLo, cur, bal, 1_000_000_000 + cur, BalanceAdjustmentType.ADJUSTMENT, true));
                } else {
                    log.debug("User already exist: {}", uid);
                }
            });

        } else if (message instanceof RemoveSymbolCommand removeSymbol) {

            final int symbol = removeSymbol.getSymbolId();
            if (hasOpenPositions(symbol)) {
                UnsafeUtils.setResultVolatile(cmd, false, CommandResultCode.VALID_FOR_MATCHING_ENGINE,
                        CommandResultCode.SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_POSITIONS);
            }
            // the matching engine checks the order book next, so the specification stays until R2
            symbolRemovalPending = true;
            pendingRemovalSymbol = symbol;
        }
        return CommandResultCode.SUCCESS; // ignored, the matching engine reports the result
    }

    private boolean hasOpenPositions(final int symbol) {
        return userProfileService.getUserProfiles().valuesStream().anyMatch(profile -> {
            final SymbolPositionRecord position = profile.getPosition(symbol);
            return position != null && position.direction != PositionDirection.EMPTY;
        });
    }

    /**
     * R2 of a symbol removal. It comes right after R1 of the removal: GroupingProcessor starts a new group with the
     * last frame of a binary command and another one after it, so no other command passes R1 in between.
     * Orders placed after the removal fail the risk check without holding funds, because the specification is gone.
     */
    private void completeSymbolRemoval(final OrderCommand cmd) {
        symbolRemovalPending = false;
        if (cmd.resultCode == CommandResultCode.SUCCESS) {
            symbolSpecificationProvider.removeSymbol(pendingRemovalSymbol);
            lastPriceCache.remove(pendingRemovalSymbol);
        }
    }

    private <R extends ReportResult> Optional<R> handleReportQuery(ReportQuery<R> reportQuery) {
        return reportQuery.process(this);
    }

    public boolean uidForThisHandler(final long uidHi, final long uidLo) {
        if (shardMask == 0L) {
            return true;
        }
        final long h = (uidHi ^ uidLo) * Sharding.UID_FIB_MULT;
        if (pow2Shards) {
            return ((h >>> 32) & shardMask) == shardId;
        }
        return Long.compareUnsigned(h - uidLo64, uidMaxOffset64) <= 0;
    }

    /**
     * Risk engine shard of a user for a power-of-two shard count, taking a bitmask ({@code numShards - 1}).
     *
     * @param uidHi     user UUID, most significant bits
     * @param uidLo     user UUID, least significant bits
     * @param shardMask number of shards - 1 (a power of two - 1)
     * @return shard id
     * @deprecated Use {@link #uidShardForCount(long, long, int)}, which supports any shard count {@code >= 1}.
     */
    @Deprecated
    public static int uidShard(final long uidHi, final long uidLo, final long shardMask) {
        return (int) ((((uidHi ^ uidLo) * Sharding.UID_FIB_MULT) >>> 32) & shardMask);
    }

    /**
     * Risk engine shard of a user across {@code numShards} shards ({@code >= 1}): the two halves of its UUID
     * mixed by one multiplication, using {@code (h >>> 32) & (numShards - 1)} for powers of two (preserving
     * compatibility with existing snapshots) and 64-bit fast range for non-power-of-two counts.
     * Snapshots and journals depend on it: it must not change between JVMs or versions.
     *
     * @param uidHi     user UUID, most significant bits
     * @param uidLo     user UUID, least significant bits
     * @param numShards total number of risk engine shards ({@code >= 1})
     * @return shard id
     */
    public static int uidShardForCount(final long uidHi, final long uidLo, final int numShards) {
        return Sharding.uidShardForCount(uidHi, uidLo, numShards);
    }

    private CommandResultCode placeOrderRiskCheck(final OrderCommand cmd) {

        final UserProfile userProfile = userProfileService.getUserProfile(cmd.uidHi, cmd.uidLo);
        if (userProfile == null) {
            cmd.resultCode = CommandResultCode.AUTH_INVALID_USER;
            log.warn("User profile {} not found", cmd.getUid());
            return CommandResultCode.AUTH_INVALID_USER;
        }

        if (userProfile.userStatus == UserStatus.SUSPENDED) {
            cmd.resultCode = CommandResultCode.RISK_USER_SUSPENDED;
            // expected rejection: no warn per order on the R1 thread
            if (logDebug) log.debug("User profile {} suspended", cmd.getUid());
            return CommandResultCode.RISK_USER_SUSPENDED;
        }

        final CoreSymbolSpecification spec = symbolSpecificationProvider.getSymbolSpecification(cmd.symbol);
        if (spec == null) {
            log.warn("Symbol {} not found", cmd.symbol);
            return CommandResultCode.INVALID_SYMBOL;
        }

        // only a resting order can expire, and not before it is placed
        if (cmd.expireAt != 0L && (cmd.orderType != OrderType.GTC || cmd.expireAt <= cmd.timestamp)) {
            return CommandResultCode.INVALID_EXPIRE_TIME;
        }

        if (cfgIgnoreRiskProcessing) {
            // skip processing
            return CommandResultCode.VALID_FOR_MATCHING_ENGINE;
        }

        // check if account has enough funds
        if (cmd.orderTakerFee < -1 || cmd.orderMakerFee < -1) {
            return CommandResultCode.RISK_INVALID_ORDER_FEE;
        }
        try {
            Math.multiplyExact(cmd.size, CoreArithmeticUtils.resolveFee(cmd.orderTakerFee, spec.takerFee));
            Math.multiplyExact(cmd.size, CoreArithmeticUtils.resolveFee(cmd.orderMakerFee, spec.makerFee));
        } catch (ArithmeticException overflow) {
            return CommandResultCode.RISK_INVALID_ORDER_FEE;
        }
        final CommandResultCode resultCode = placeOrder(cmd, userProfile, spec);

        if (resultCode != CommandResultCode.VALID_FOR_MATCHING_ENGINE) {
            if (log.isWarnEnabled()) {
                log.warn("{} risk result={} uid={}: Can not place {}", cmd.getOrderId(), resultCode, userProfile.uid(), cmd);
                log.warn("{} accounts:{}", cmd.getOrderId(), userProfile.accountsToString());
            }
            return CommandResultCode.RISK_NSF;
        }

        return resultCode;
    }


    private CommandResultCode placeOrder(final OrderCommand cmd,
                                         final UserProfile userProfile,
                                         final CoreSymbolSpecification spec) {


        if (spec.type == SymbolType.CURRENCY_EXCHANGE_PAIR) {

            return placeExchangeOrder(cmd, userProfile, spec);

        } else if (spec.type == SymbolType.FUTURES_CONTRACT) {

            if (!cfgMarginTradingEnabled) {
                return CommandResultCode.RISK_MARGIN_TRADING_DISABLED;
            }

            if (cmd.size <= 0) {
                return CommandResultCode.RISK_NSF;
            }

            SymbolPositionRecord position = userProfile.getPosition(spec.symbolId);
            if (position == null) {
                position = objectsPool.get(ObjectsPool.SYMBOL_POSITION_RECORD, SymbolPositionRecord::new);
                position.initialize(userProfile.uidHi, userProfile.uidLo, spec.symbolId, spec.quoteCurrency);
                userProfile.putPosition(position);
            }

            final boolean canPlaceOrder = canPlaceMarginOrder(cmd, userProfile, spec, position);
            if (canPlaceOrder) {
                position.pendingHold(cmd.action, cmd.size);
                return CommandResultCode.VALID_FOR_MATCHING_ENGINE;
            } else {
                // try to cleanup position if refusing to place
                if (position.isEmpty()) {
                    removePositionRecord(position, userProfile);
                }
                return CommandResultCode.RISK_NSF;
            }

        } else {
            return CommandResultCode.UNSUPPORTED_SYMBOL_TYPE;
        }
    }

    private CommandResultCode placeExchangeOrder(final OrderCommand cmd,
                                                 final UserProfile userProfile,
                                                 final CoreSymbolSpecification spec) {

        final int currency = (cmd.action == OrderAction.BID) ? spec.quoteCurrency : spec.baseCurrency;

        // futures positions check for this currency
        long freeFuturesMargin = 0L;
        if (cfgMarginTradingEnabled) {
            final SymbolPositionRecord single = userProfile.getSinglePosition();
            if (single != null) {
                freeFuturesMargin = freeFuturesMargin(single, currency);
            } else if (userProfile.getPositionsMap() != null) {
                for (final SymbolPositionRecord position : userProfile.getPositionsMap()) {
                    freeFuturesMargin += freeFuturesMargin(position, currency);
                }
            }
        }

        final long size = cmd.size;
        final boolean budgetOrder = isBudgetOrder(cmd);
        final long orderHoldAmount;
        try {
            if (size <= 0 || cmd.price < 0) {
                return CommandResultCode.RISK_NSF;
            }

            if (cmd.action == OrderAction.BID) {
                if ((budgetOrder && cmd.reserveBidPrice != cmd.price) || cmd.reserveBidPrice < cmd.price) {
                    return CommandResultCode.RISK_INVALID_RESERVE_BID_PRICE;
                }
                orderHoldAmount = budgetOrder
                        ? CoreArithmeticUtils.calculateAmountBidTakerFeeForBudget(size, cmd.price, cmd.orderTakerFee, spec)
                        : CoreArithmeticUtils.calculateAmountBidHold(size, cmd.reserveBidPrice, reservationFee(cmd, spec), spec);
            } else {
                final long fee = reservationFee(cmd, spec);
                final long requiredFee = budgetOrder ? Math.multiplyExact(size, fee) : fee;
                if (Math.multiplyExact(cmd.price, spec.quoteScaleK) < requiredFee) {
                    return CommandResultCode.RISK_ASK_PRICE_LOWER_THAN_FEE;
                }
                orderHoldAmount = Math.multiplyExact(size, spec.baseScaleK);
            }
        } catch (ArithmeticException overflow) {
            return CommandResultCode.RISK_NSF;
        }
        if (orderHoldAmount < 0) {
            return CommandResultCode.RISK_NSF;
        }

        if (logDebug) {
            log.debug("R1 uid={} : orderHoldAmount={} vs userProfile.getAccountBalance({})={} + freeFuturesMargin={}",
                    userProfile.uid(), orderHoldAmount, currency, userProfile.getAccountBalance(currency), freeFuturesMargin);
        }

        final long balance = userProfile.getAccountBalance(currency);
        try {
            final long available = Math.addExact(balance, freeFuturesMargin);
            final long remaining = Math.subtractExact(balance, orderHoldAmount);
            if (available < orderHoldAmount) {
                return CommandResultCode.RISK_NSF;
            }
            userProfile.setAccountBalance(currency, remaining);
            return CommandResultCode.VALID_FOR_MATCHING_ENGINE;
        } catch (ArithmeticException overflow) {
            return CommandResultCode.RISK_NSF;
        }
    }

    private static boolean isBudgetOrder(OrderCommand cmd) {
        return cmd.command == OrderCommandType.PLACE_ORDER
                && (cmd.orderType == OrderType.FOK_BUDGET || cmd.orderType == OrderType.IOC_BUDGET);
    }

    private static long reservationFee(OrderCommand cmd, CoreSymbolSpecification spec) {
        return cmd.command == OrderCommandType.PLACE_ORDER && cmd.orderType != OrderType.GTC
                ? CoreArithmeticUtils.resolveFee(cmd.orderTakerFee, spec.takerFee)
                : CoreArithmeticUtils.bidHoldFee(cmd.orderTakerFee, cmd.orderMakerFee, spec);
    }


    /**
     * Checks:
     * 1. Users account balance
     * 2. Margin
     * 3. Current limit orders
     * <p>
     * NOTE: Current implementation does not care about accounts and positions quoted in different currencies
     *
     * @param cmd         - order command
     * @param userProfile - user profile
     * @param spec        - symbol specification
     * @param position    - users position
     * @return true if placing is allowed
     */
    private boolean canPlaceMarginOrder(final OrderCommand cmd,
                                        final UserProfile userProfile,
                                        final CoreSymbolSpecification spec,
                                        final SymbolPositionRecord position) {

        final long newRequiredMarginForSymbol = position.calculateRequiredMarginForOrder(spec, cmd.action, cmd.size);
        if (newRequiredMarginForSymbol == -1) {
            // always allow placing a new order if it would not increase exposure
            return true;
        }

        // extra margin is required

        final int symbol = cmd.symbol;
        // calculate free margin for all positions same currency
        long freeMargin = 0L;
        final SymbolPositionRecord single = userProfile.getSinglePosition();
        if (single != null) {
            freeMargin = addFreeMargin(freeMargin, single, symbol, spec, position);
        } else if (userProfile.getPositionsMap() != null) {
            for (final SymbolPositionRecord positionRecord : userProfile.getPositionsMap()) {
                freeMargin = addFreeMargin(freeMargin, positionRecord, symbol, spec, position);
            }
        }

//        log.debug("newMargin={} <= account({})={} + free {}",
//                newRequiredMarginForSymbol, position.currency, userProfile.accounts.get(position.currency), freeMargin);

        // check if current balance and margin can cover new required margin for symbol position
        return newRequiredMarginForSymbol <= userProfile.getAccountBalance(position.currency) + freeMargin;
    }

    // free margin of a position in the currency: P&L minus the required margin, 0 for other currencies
    private long freeFuturesMargin(final SymbolPositionRecord position, final int currency) {
        if (position.currency != currency) {
            return 0L;
        }
        final int recSymbol = position.symbol;
        final CoreSymbolSpecification spec2 = symbolSpecificationProvider.getSymbolSpecification(recSymbol);
        return position.estimateProfit(spec2, lastPriceCache.get(recSymbol)) - position.calculateRequiredMarginForFutures(spec2);
    }

    // one step of the free margin loop in canPlaceMarginOrder: the position of the order's symbol
    // adds its own P&L while newRequiredMarginForSymbol accounts for its margin
    private long addFreeMargin(final long freeMargin,
                               final SymbolPositionRecord positionRecord,
                               final int symbol,
                               final CoreSymbolSpecification spec,
                               final SymbolPositionRecord position) {
        final int recSymbol = positionRecord.symbol;
        if (recSymbol != symbol) {
            if (positionRecord.currency == spec.quoteCurrency) {
                final CoreSymbolSpecification spec2 = symbolSpecificationProvider.getSymbolSpecification(recSymbol);
                // add P&L subtract margin
                return freeMargin + positionRecord.estimateProfit(spec2, lastPriceCache.get(recSymbol))
                        - positionRecord.calculateRequiredMarginForFutures(spec2);
            }
            return freeMargin;
        }
        return freeMargin + position.estimateProfit(spec, lastPriceCache.get(spec.symbolId));
    }

    public boolean handlerRiskRelease(final long seq, final OrderCommand cmd) {

        final int symbol = cmd.symbol;

        if (cmd.command == OrderCommandType.ORDER_BOOK_REQUEST) {
            // The results stage may release the snapshot while R2 runs, so the matching engine copies the best prices.
            // A zero-depth request omits both sides even when the book has orders.
            if (cfgMarginTradingEnabled && cmd.resultCode == CommandResultCode.SUCCESS && cmd.size != 0) {
                updateLastPrice(symbol, cmd.price, cmd.reserveBidPrice);
            }
            return false;
        }

        final L2MarketData marketData = cmd.marketData;
        MatcherTradeEvent mte = cmd.matcherEvent;

        // skip events processing if no events (or if contains BINARY EVENT)
        if (marketData == null && (mte == null || mte.eventType == MatcherEventType.BINARY_EVENT)) {
            if (symbolRemovalPending) {
                completeSymbolRemoval(cmd);
            }
            return false;
        }

        final CoreSymbolSpecification spec = symbolSpecificationProvider.getSymbolSpecification(symbol);
        if (spec == null) {
            throw new IllegalStateException("Symbol not found: " + symbol);
        }

        final boolean takerSell = cmd.action == OrderAction.ASK;

        if (mte != null && mte.eventType != MatcherEventType.BINARY_EVENT) {
            // at least one event to process, resolving primary/taker user profile
            // TODO processing order is reversed
            if (spec.type == SymbolType.CURRENCY_EXCHANGE_PAIR) {

                final UserProfile takerUp = uidForThisHandler(cmd.uidHi, cmd.uidLo)
                        ? userProfileService.getUserProfileOrAddSuspended(cmd.uidHi, cmd.uidLo)
                        : null;

                // REJECT always comes first; REDUCE is always single event
                if (mte.eventType == MatcherEventType.REDUCE || mte.eventType == MatcherEventType.REJECT) {
                    if (takerUp != null) {
                        handleMatcherRejectReduceEventExchange(cmd, mte, spec, takerSell, takerUp);
                    }
                    mte = mte.nextEvent;
                }

                if (mte != null) {
                    if (takerSell) {
                        handleMatcherEventsExchangeSell(mte, spec, takerUp, cmd.orderTakerFee);
                    } else {
                        handleMatcherEventsExchangeBuy(mte, spec, takerUp, cmd);
                    }
                }
            } else {

                final UserProfile takerUp = uidForThisHandler(cmd.uidHi, cmd.uidLo) ? userProfileService.getUserProfileOrAddSuspended(cmd.uidHi, cmd.uidLo) : null;

                // for margin-mode symbols also resolve position record
                final SymbolPositionRecord takerSpr = (takerUp != null) ? takerUp.getPositionRecordOrThrowEx(symbol) : null;
                do {
                    handleMatcherEventMargin(mte, spec, cmd.action, cmd.orderTakerFee, mte.getMatchedOrderMakerFee(), takerUp, takerSpr);
                    mte = mte.nextEvent;
                } while (mte != null);
            }
        }

        // A zero-depth refresh omits prices even when the book is not empty.
        if (marketData != null && cfgMarginTradingEnabled && cfgL2RefreshDepth != 0) {
            updateLastPrice(symbol,
                    (marketData.askSize != 0) ? marketData.askPrices[0] : Long.MAX_VALUE,
                    (marketData.bidSize != 0) ? marketData.bidPrices[0] : 0);
        }

        return false;
    }

    private void updateLastPrice(final int symbol, final long askPrice, final long bidPrice) {
        final RiskEngine.LastPriceCacheRecord record = lastPriceCache.getIfAbsentPut(symbol, RiskEngine.LastPriceCacheRecord::new);
        record.askPrice = askPrice;
        record.bidPrice = bidPrice;
    }

    private long calculateLockedMargin(UserProfile userProfile, int currency) {
        final SymbolPositionRecord single = userProfile.getSinglePosition();
        if (single != null) {
            return lockedMargin(single, currency);
        }
        long locked = 0;
        if (userProfile.getPositionsMap() != null) {
            for (SymbolPositionRecord position : userProfile.getPositionsMap()) {
                locked += lockedMargin(position, currency);
            }
        }
        return locked;
    }

    private long lockedMargin(final SymbolPositionRecord position, final int currency) {
        if (position.currency != currency) {
            return 0L;
        }
        return position.calculateRequiredMarginForFutures(symbolSpecificationProvider.getSymbolSpecification(position.symbol));
    }

    private void handleMatcherEventMargin(final MatcherTradeEvent ev,
                                          final CoreSymbolSpecification spec,
                                          final OrderAction takerAction,
                                          final long takerFee,
                                          final long makerFee,
                                          final UserProfile takerUp,
                                          final SymbolPositionRecord takerSpr) {

        if (ev.eventType == MatcherEventType.EXPIRE) {
            // expired maker: release its pending hold; the taker is not involved
            if (uidForThisHandler(ev.matchedOrderUidHi, ev.matchedOrderUidLo)) {
                final UserProfile maker = userProfileService.getUserProfileOrAddSuspended(ev.matchedOrderUidHi, ev.matchedOrderUidLo);
                final SymbolPositionRecord makerSpr = maker.getPositionRecordOrThrowEx(spec.symbolId);
                makerSpr.pendingRelease(takerAction.opposite(), ev.size);
                if (makerSpr.isEmpty()) {
                    removePositionRecord(makerSpr, maker);
                }
            }
            return;
        }

        if (takerUp != null) {
            if (ev.eventType == MatcherEventType.TRADE) {
                // update taker's position
                final long sizeOpen = takerSpr.updatePositionForMarginTrade(takerAction, ev.size, ev.price);
                final long fee = ((takerFee != -1) ? takerFee : spec.takerFee) * sizeOpen;
                takerUp.addAccountBalance(spec.quoteCurrency, -fee);
                fees.addAndGet(spec.quoteCurrency, fee);
            } else if (ev.eventType == MatcherEventType.REJECT || ev.eventType == MatcherEventType.REDUCE) {
                takerSpr.pendingRelease(takerAction, ev.size);
            }
            if (takerSpr.isEmpty()) {
                removePositionRecord(takerSpr, takerUp);
            }
        }

        if (ev.eventType == MatcherEventType.TRADE && uidForThisHandler(ev.matchedOrderUidHi, ev.matchedOrderUidLo)) {
            // update maker's position
            final UserProfile maker = userProfileService.getUserProfileOrAddSuspended(ev.matchedOrderUidHi, ev.matchedOrderUidLo);
            final SymbolPositionRecord makerSpr = maker.getPositionRecordOrThrowEx(spec.symbolId);
            long sizeOpen = makerSpr.updatePositionForMarginTrade(takerAction.opposite(), ev.size, ev.price);
            final long fee = ((makerFee != -1) ? makerFee : spec.makerFee) * sizeOpen;
            maker.addAccountBalance(spec.quoteCurrency, -fee);
            fees.addAndGet(spec.quoteCurrency, fee);
            if (makerSpr.isEmpty()) {
                removePositionRecord(makerSpr, maker);
            }
        }

    }

    private void handleMatcherRejectReduceEventExchange(final OrderCommand cmd,
                                                        final MatcherTradeEvent ev,
                                                        final CoreSymbolSpecification spec,
                                                        final boolean takerSell,
                                                        final UserProfile taker) {

        //log.debug("REDUCE/REJECT {} {}", cmd, ev);

        // for cancel/rejection only one party is involved
        if (takerSell) {

            taker.addAccountBalance(spec.baseCurrency, CoreArithmeticUtils.calculateAmountAsk(ev.size, spec));

        } else {

            if (isBudgetOrder(cmd)) {
                // the reject comes first in the chain: nothing after it means nothing traded, so release the whole budget;
                // after a partial fill the trade handler returns the unspent budget, so here only the taker fee of the rejected lots
                if (ev.nextEvent == null) {
                    taker.addAccountBalance(spec.quoteCurrency, CoreArithmeticUtils.calculateAmountBidTakerFeeForBudget(ev.size, ev.price, cmd.orderTakerFee, spec));
                } else {
                    taker.addAccountBalance(spec.quoteCurrency, ev.size * CoreArithmeticUtils.resolveFee(cmd.orderTakerFee, spec.takerFee));
                }
            } else {
                taker.addAccountBalance(spec.quoteCurrency, CoreArithmeticUtils.calculateAmountBidHold(ev.size, ev.bidderHoldPrice, reservationFee(cmd, spec), spec));
            }
        }

    }


    private void handleMatcherEventsExchangeSell(MatcherTradeEvent ev,
                                                 final CoreSymbolSpecification spec,
                                                 final UserProfile taker,
                                                 final long orderTakerFee) {

        //log.debug("TRADE EXCH SELL {}", ev);

        long takerSizeForThisHandler = 0L;

        long takerSizePriceForThisHandler = 0L;

        final int quoteCurrency = spec.quoteCurrency;
        long makerFees = 0L;
        while (ev != null) {

            if (ev.eventType == MatcherEventType.EXPIRE) {
                // expired buying maker: release its hold as a cancellation would
                if (uidForThisHandler(ev.matchedOrderUidHi, ev.matchedOrderUidLo)) {
                    final UserProfile maker = userProfileService.getUserProfileOrAddSuspended(ev.matchedOrderUidHi, ev.matchedOrderUidLo);
                    final long holdFee = CoreArithmeticUtils.bidHoldFee(ev.getMatchedOrderTakerFee(), ev.getMatchedOrderMakerFee(), spec);
                    maker.addAccountBalance(quoteCurrency, CoreArithmeticUtils.calculateAmountBidHold(ev.size, ev.bidderHoldPrice, holdFee, spec));
                }
                ev = ev.nextEvent;
                continue;
            }

            assert ev.eventType == MatcherEventType.TRADE;

            // aggregate transfers for selling taker
            if (taker != null) {
                takerSizePriceForThisHandler += ev.size * ev.price;
                takerSizeForThisHandler += ev.size;
            }

            // process transfers for buying maker
            if (uidForThisHandler(ev.matchedOrderUidHi, ev.matchedOrderUidLo)) {
                final long size = ev.size;
                final UserProfile maker = userProfileService.getUserProfileOrAddSuspended(ev.matchedOrderUidHi, ev.matchedOrderUidLo);


                // buying, use bidderHoldPrice to calculate released amount based on price difference
                final long priceDiff = ev.bidderHoldPrice - ev.price;
                final long amountDiffToReleaseInQuoteCurrency = CoreArithmeticUtils.calculateAmountBidReleaseCorrMaker(
                        size, priceDiff, spec, ev.getMatchedOrderTakerFee(), ev.getMatchedOrderMakerFee());
                maker.addAccountBalance(quoteCurrency, amountDiffToReleaseInQuoteCurrency);

                final long gainedAmountInBaseCurrency = CoreArithmeticUtils.calculateAmountAsk(size, spec);
                maker.addAccountBalance(spec.baseCurrency, gainedAmountInBaseCurrency);

                makerFees += CoreArithmeticUtils.resolveFee(ev.getMatchedOrderMakerFee(), spec.makerFee) * size;
            }
            ev = ev.nextEvent;
        }

        final long takerFees = CoreArithmeticUtils.resolveFee(orderTakerFee, spec.takerFee) * takerSizeForThisHandler;

        if (taker != null) {
            taker.addAccountBalance(quoteCurrency, takerSizePriceForThisHandler * spec.quoteScaleK - takerFees);
        }

        if (takerSizeForThisHandler != 0 || makerFees != 0) {
            fees.addAndGet(quoteCurrency, takerFees + makerFees);
        }
    }

    private void handleMatcherEventsExchangeBuy(MatcherTradeEvent ev,
                                                final CoreSymbolSpecification spec,
                                                final UserProfile taker,
                                                final OrderCommand cmd) {
        //log.debug("TRADE EXCH BUY {}", ev);

        long takerSizeForThisHandler = 0L;

        long takerSizePriceSum = 0L;
        long takerSizePriceHeldSum = 0L;

        final int quoteCurrency = spec.quoteCurrency;

        long makerFees = 0L;
        while (ev != null) {

            if (ev.eventType == MatcherEventType.EXPIRE) {
                // expired selling maker: return the base currency it held
                if (uidForThisHandler(ev.matchedOrderUidHi, ev.matchedOrderUidLo)) {
                    final UserProfile maker = userProfileService.getUserProfileOrAddSuspended(ev.matchedOrderUidHi, ev.matchedOrderUidLo);
                    maker.addAccountBalance(spec.baseCurrency, CoreArithmeticUtils.calculateAmountAsk(ev.size, spec));
                }
                ev = ev.nextEvent;
                continue;
            }

            assert ev.eventType == MatcherEventType.TRADE;

            // perform transfers for taker
            if (taker != null) {

                takerSizePriceSum += ev.size * ev.price;
                takerSizePriceHeldSum += ev.size * ev.bidderHoldPrice;

                takerSizeForThisHandler += ev.size;
            }

            // process transfers for maker
            if (uidForThisHandler(ev.matchedOrderUidHi, ev.matchedOrderUidLo)) {
                final long size = ev.size;
                final UserProfile maker = userProfileService.getUserProfileOrAddSuspended(ev.matchedOrderUidHi, ev.matchedOrderUidLo);
                final long makerFee = CoreArithmeticUtils.resolveFee(ev.getMatchedOrderMakerFee(), spec.makerFee) * size;
                maker.addAccountBalance(quoteCurrency, CoreArithmeticUtils.calculateAmountBid(size, ev.price, spec) - makerFee);
                makerFees += makerFee;
            }
            ev = ev.nextEvent;
        }

        final long takerFee = CoreArithmeticUtils.resolveFee(cmd.orderTakerFee, spec.takerFee);

        if (taker != null) {

            if (isBudgetOrder(cmd)) {
                // budget orders hold the whole budget: return what was not spent. The taker fee held for the
                // rejected lots of a partially filled IOC_BUDGET is returned by the reject handler, not here.
                takerSizePriceHeldSum = cmd.price;
            }

            final long unusedFee = reservationFee(cmd, spec) - takerFee;
            taker.addAccountBalance(quoteCurrency,
                    (takerSizePriceHeldSum - takerSizePriceSum) * spec.quoteScaleK + unusedFee * takerSizeForThisHandler);
            taker.addAccountBalance(spec.baseCurrency, takerSizeForThisHandler * spec.baseScaleK);
        }

        if (takerSizeForThisHandler != 0 || makerFees != 0) {
            fees.addAndGet(quoteCurrency, takerFee * takerSizeForThisHandler + makerFees);
        }
    }

    private void removePositionRecord(SymbolPositionRecord record, UserProfile userProfile) {
        userProfile.addAccountBalance(record.currency, record.profit);
        userProfile.removePosition(record.symbol);
        objectsPool.put(ObjectsPool.SYMBOL_POSITION_RECORD, record);
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {

        bytes.writeInt(shardId).writeLong(shardMask);

        symbolSpecificationProvider.writeMarshallable(bytes);
        userProfileService.writeMarshallable(bytes);
        binaryCommandsProcessor.writeMarshallable(bytes);
        SerializationUtils.marshallIntHashMap(lastPriceCache, bytes);
        SerializationUtils.marshallIntLongHashtable(fees, bytes);
        SerializationUtils.marshallIntLongHashMap(adjustments, bytes);
        SerializationUtils.marshallIntLongHashMap(suspends, bytes);
    }

    public void reset() {
        symbolRemovalPending = false;
        userProfileService.reset();
        symbolSpecificationProvider.reset();
        binaryCommandsProcessor.reset();
        lastPriceCache.clear();
        fees.clear();
        adjustments.clear();
        suspends.clear();
    }

    public SymbolSpecificationProvider getSymbolSpecificationProvider() {
        return this.symbolSpecificationProvider;
    }

    public UserProfileService getUserProfileService() {
        return this.userProfileService;
    }

    public BinaryCommandsProcessor getBinaryCommandsProcessor() {
        return this.binaryCommandsProcessor;
    }

    public IntObjectHashMap<LastPriceCacheRecord> getLastPriceCache() {
        return this.lastPriceCache;
    }

    public IntLongHashMap copyFees() {
        final IntLongHashMap snapshot = new IntLongHashMap(Math.toIntExact(fees.size()));
        fees.forEach(snapshot::put);
        return snapshot;
    }

    public IntLongHashMap getAdjustments() {
        return this.adjustments;
    }

    public IntLongHashMap getSuspends() {
        return this.suspends;
    }

    public ObjectsPool getObjectsPool() {
        return this.objectsPool;
    }

    public int getShardId() {
        return this.shardId;
    }

    public long getShardMask() {
        return this.shardMask;
    }

    public String getExchangeId() {
        return this.exchangeId;
    }

    public Path getFolder() {
        return this.folder;
    }

    public boolean isCfgIgnoreRiskProcessing() {
        return this.cfgIgnoreRiskProcessing;
    }

    public boolean isCfgMarginTradingEnabled() {
        return this.cfgMarginTradingEnabled;
    }

    public ISerializationProcessor getSerializationProcessor() {
        return this.serializationProcessor;
    }

    public boolean isLogDebug() {
        return this.logDebug;
    }

    private record State(SymbolSpecificationProvider symbolSpecificationProvider,
                         UserProfileService userProfileService,
                         BinaryCommandsProcessor binaryCommandsProcessor,
                         IntObjectHashMap<LastPriceCacheRecord> lastPriceCache,
                         IntLongHashtable fees,
                         IntLongHashMap adjustments,
                         IntLongHashMap suspends) {
    }
}
