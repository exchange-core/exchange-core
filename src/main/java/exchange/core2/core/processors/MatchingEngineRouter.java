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

import exchange.core2.collections.objpool.ObjectsPool;
import exchange.core2.core.common.CoreSymbolSpecification;
import exchange.core2.core.common.L2MarketDataDelta;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.SymbolType;
import exchange.core2.core.common.api.binary.BatchAddAccountsCommand;
import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.api.binary.BinaryDataCommand;
import exchange.core2.core.common.api.binary.RemoveSymbolCommand;
import exchange.core2.core.common.api.reports.ReportQuery;
import exchange.core2.core.common.api.reports.ReportResult;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import exchange.core2.core.common.config.*;
import exchange.core2.core.orderbook.IOrderBook;
import exchange.core2.core.orderbook.OrderBookEventsHelper;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.core.processors.journaling.ISerializationProcessor;
import exchange.core2.core.utils.SerializationUtils;
import exchange.core2.core.utils.UnsafeUtils;
import net.openhft.chronicle.bytes.BytesOut;
import net.openhft.chronicle.bytes.WriteBytesMarshallable;
import org.eclipse.collections.impl.map.mutable.primitive.IntObjectHashMap;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.HashMap;
import java.util.Optional;

public final class MatchingEngineRouter implements WriteBytesMarshallable {

    private static final Logger log = LoggerFactory.getLogger(MatchingEngineRouter.class);

    public static final ISerializationProcessor.SerializedModuleType MODULE_ME =
            ISerializationProcessor.SerializedModuleType.MATCHING_ENGINE_ROUTER;

    // state
    private final BinaryCommandsProcessor binaryCommandsProcessor;

    // symbol->OB
    private final IntObjectHashMap<IOrderBook> orderBooks;

    private final IOrderBook.OrderBookFactory orderBookFactory;

    private final OrderBookEventsHelper eventsHelper;

    // local objects pool for order books
    private final ObjectsPool objectsPool;

    // sharding by symbolId (inline primitive fields: zero indirection / zero invokeinterface on hot path)
    private final int shardId;
    private final long shardMask;
    private final long symbolOwnerMask;
    private final long symbolFastModC;
    private final long symbolFastModLimit;
    private final long symbolShardOffset;

    private final String exchangeId; // TODO validate
    private final Path folder;

    private final OrdersProcessingConfiguration ordersProcCfg;
    private final boolean cfgMarginTradingEnabled;

    private final boolean cfgSendL2ForEveryCmd;
    private final int cfgL2RefreshDepth;

    private final ISerializationProcessor serializationProcessor;

    private final LoggingConfiguration loggingCfg;
    private final boolean logDebug;

    public MatchingEngineRouter(final int shardId,
                                final long numShards,
                                final ISerializationProcessor serializationProcessor,
                                final IOrderBook.OrderBookFactory orderBookFactory,
                                final SharedPool sharedPool,
                                final ExchangeConfiguration exchangeCfg) {

        final int numShardsInt = Sharding.validateCount(numShards);

        final InitialStateConfiguration initStateCfg = exchangeCfg.getInitStateCfg();

        this.exchangeId = initStateCfg.getExchangeId();
        this.folder = Paths.get(DiskSerializationProcessorConfiguration.DEFAULT_FOLDER);

        this.shardId = shardId;
        this.shardMask = numShards - 1;
        this.symbolOwnerMask = Sharding.symbolOwnerMask64(shardId, numShardsInt);
        this.symbolFastModC = Sharding.symbolFastModC(numShardsInt);
        this.symbolFastModLimit = this.symbolFastModC - 1L;
        this.symbolShardOffset = Sharding.symbolShardOffset(shardId, numShardsInt);
        this.serializationProcessor = serializationProcessor;
        this.orderBookFactory = orderBookFactory;
        this.eventsHelper = new OrderBookEventsHelper(sharedPool::getChain);
        this.ordersProcCfg = exchangeCfg.getOrdersProcessingCfg();

        this.loggingCfg = exchangeCfg.getLoggingCfg();
        this.logDebug = loggingCfg.getLoggingLevels().contains(LoggingConfiguration.LoggingLevel.LOGGING_MATCHING_DEBUG);

        // initialize object pools // TODO move to perf config
        final HashMap<Integer, Integer> objectsPoolConfig = new HashMap<>();
        objectsPoolConfig.put(ObjectsPool.DIRECT_ORDER, 1024 * 1024);
        objectsPoolConfig.put(ObjectsPool.DIRECT_BUCKET, 1024 * 64);
        objectsPoolConfig.put(ObjectsPool.ART_NODE_4, 1024 * 32);
        objectsPoolConfig.put(ObjectsPool.ART_NODE_16, 1024 * 16);
        objectsPoolConfig.put(ObjectsPool.ART_NODE_48, 1024 * 8);
        objectsPoolConfig.put(ObjectsPool.ART_NODE_256, 1024 * 4);
        this.objectsPool = new ObjectsPool(objectsPoolConfig);

        if (ISerializationProcessor.canLoadFromSnapshot(serializationProcessor, initStateCfg, shardId, MODULE_ME)) {

            final DeserializedData deserialized = serializationProcessor.loadData(
                    serializationProcessor.resolveSnapshotId(initStateCfg),
                    ISerializationProcessor.SerializedModuleType.MATCHING_ENGINE_ROUTER,
                    shardId,
                    bytesIn -> {
                        if (shardId != bytesIn.readInt()) {
                            throw new IllegalStateException("wrong shardId");
                        }
                        if (shardMask != bytesIn.readLong()) {
                            throw new IllegalStateException("wrong shardMask");
                        }

                        final BinaryCommandsProcessor bcp = new BinaryCommandsProcessor(
                                this::handleBinaryMessage,
                                this::handleReportQuery,
                                sharedPool,
                                exchangeCfg.getReportsQueriesCfg(),
                                bytesIn,
                                shardId + 1024);

                        final IntObjectHashMap<IOrderBook> ob = SerializationUtils.readIntHashMap(
                                bytesIn,
                                bytes -> IOrderBook.create(bytes, objectsPool, eventsHelper, loggingCfg, ordersProcCfg));

                        return new DeserializedData(bcp, ob);
                    });

            this.binaryCommandsProcessor = deserialized.binaryCommandsProcessor();
            this.orderBooks = deserialized.orderBooks();

        } else {
            this.binaryCommandsProcessor = new BinaryCommandsProcessor(
                    this::handleBinaryMessage,
                    this::handleReportQuery,
                    sharedPool,
                    exchangeCfg.getReportsQueriesCfg(),
                    shardId + 1024);

            this.orderBooks = new IntObjectHashMap<>();
        }

        this.cfgMarginTradingEnabled = ordersProcCfg.getMarginTradingMode() == OrdersProcessingConfiguration.MarginTradingMode.MARGIN_TRADING_ENABLED;

        final PerformanceConfiguration perfCfg = exchangeCfg.getPerformanceCfg();
        this.cfgSendL2ForEveryCmd = perfCfg.isSendL2ForEveryCmd();
        this.cfgL2RefreshDepth = perfCfg.getL2RefreshDepth();
    }

    public void processOrder(long seq, OrderCommand cmd) {
        processOrder(seq, cmd, null);
    }

    public void processOrder(long seq, OrderCommand cmd, L2MarketDataDelta deltaBuffer) {

        final OrderCommandType command = cmd.command;

        if (command == OrderCommandType.MOVE_ORDER
                || command == OrderCommandType.CANCEL_ORDER
                || command == OrderCommandType.PLACE_ORDER
                || command == OrderCommandType.REDUCE_ORDER
                || command == OrderCommandType.ORDER_BOOK_REQUEST) {
            // process specific symbol group only
            if (symbolForThisHandler(cmd.symbol)) {
                processMatchingCommand(seq, cmd, deltaBuffer);
            }
        } else if (command == OrderCommandType.BINARY_DATA_QUERY || command == OrderCommandType.BINARY_DATA_COMMAND) {

            final CommandResultCode resultCode = binaryCommandsProcessor.acceptBinaryFrame(cmd);
            if (shardId == 0 && resultCode != null) {
                cmd.resultCode = resultCode;
            }

        } else if (command == OrderCommandType.RESET) {
            // process all symbols groups, only processor 0 writes result
            orderBooks.clear();
            binaryCommandsProcessor.reset();
            if (shardId == 0) {
                cmd.resultCode = CommandResultCode.SUCCESS;
            }

        } else if (command == OrderCommandType.NOP) {
            if (shardId == 0) {
                cmd.resultCode = CommandResultCode.SUCCESS;
            }

        } else if (command == OrderCommandType.PERSIST_STATE_MATCHING) {
            final boolean isSuccess = serializationProcessor.storeData(
                    cmd.orderIdLo,
                    seq,
                    cmd.timestamp,
                    ISerializationProcessor.SerializedModuleType.MATCHING_ENGINE_ROUTER,
                    shardId,
                    this);
            // Send ACCEPTED because this is a first command in series. Risk engine is second - so it will return SUCCESS
            UnsafeUtils.setResultVolatile(cmd, isSuccess, CommandResultCode.ACCEPTED, CommandResultCode.STATE_PERSIST_MATCHING_ENGINE_FAILED);
        }

    }

    private CommandResultCode handleBinaryMessage(final BinaryDataCommand message, final OrderCommand cmd) {

        if (message instanceof BatchAddSymbolsCommand) {
            final IntObjectHashMap<CoreSymbolSpecification> symbols = ((BatchAddSymbolsCommand) message).getSymbols();
            symbols.forEach(this::addSymbol);
        } else if (message instanceof BatchAddAccountsCommand) {
            // do nothing
        } else if (message instanceof RemoveSymbolCommand removeSymbol) {
            removeSymbol(removeSymbol.getSymbolId(), cmd);
            return null; // the shard owning the symbol reports the result
        }
        return CommandResultCode.SUCCESS;
    }

    private <R extends ReportResult> Optional<R> handleReportQuery(ReportQuery<R> reportQuery) {
        return reportQuery.process(this);
    }


    public boolean symbolForThisHandler(final int symbol) {
        final long mask = this.symbolOwnerMask;
        if (mask != 0L) {
            return ((mask >>> symbol) & 1L) != 0L;
        }
        return Long.compareUnsigned((Integer.toUnsignedLong(symbol) + symbolShardOffset) * symbolFastModC, symbolFastModLimit) <= 0;
    }

    public long getSymbolOwnerMask() {
        return symbolOwnerMask;
    }

    public long getSymbolFastModC() {
        return symbolFastModC;
    }

    public long getSymbolShardOffset() {
        return symbolShardOffset;
    }


    private void addSymbol(final CoreSymbolSpecification spec) {

//        log.debug("ME add symbolSpecification: {}", symbolSpecification);

        if (spec.type != SymbolType.CURRENCY_EXCHANGE_PAIR && !cfgMarginTradingEnabled) {
            log.warn("Margin symbols are not allowed: {}", spec);
        }

        if (orderBooks.get(spec.symbolId) == null) {
            orderBooks.put(spec.symbolId, orderBookFactory.create(spec, objectsPool, eventsHelper, loggingCfg, ordersProcCfg));
        } else {
            log.warn("OrderBook for symbol id={} already exists! Can not add symbol: {}", spec.symbolId, spec);
        }
    }

    /**
     * Every shard creates a book for every symbol, but only the owner shard gets its orders, so the other copies stay
     * empty and are dropped whatever the owner decides. The owner removes an empty book and reports the result,
     * unless the risk engine has already rejected the removal.
     */
    private void removeSymbol(final int symbolId, final OrderCommand cmd) {

        if (!symbolForThisHandler(symbolId)) {
            orderBooks.remove(symbolId);
            return;
        }

        if (cmd.resultCode != CommandResultCode.VALID_FOR_MATCHING_ENGINE) {
            return;
        }

        final IOrderBook orderBook = orderBooks.get(symbolId);
        if (orderBook == null) {
            cmd.resultCode = CommandResultCode.SYMBOL_MGMT_SYMBOL_NOT_FOUND;
        } else if (orderBook.getOrdersNum(OrderAction.ASK) != 0 || orderBook.getOrdersNum(OrderAction.BID) != 0) {
            cmd.resultCode = CommandResultCode.SYMBOL_MGMT_SYMBOL_NOT_REMOVABLE_HAS_ORDERS;
        } else {
            orderBooks.remove(symbolId);
            cmd.resultCode = CommandResultCode.SUCCESS;
        }
    }

    private void processMatchingCommand(final long seq, final OrderCommand cmd, final L2MarketDataDelta delta) {

        final IOrderBook orderBook = orderBooks.get(cmd.symbol);
        if (orderBook == null) {
            cmd.resultCode = CommandResultCode.MATCHING_INVALID_ORDER_BOOK_ID;
            return;
        }
        if (delta == null) {
            cmd.resultCode = IOrderBook.processCommand(orderBook, cmd);
        } else {
            delta.resetRows();
            cmd.marketDataDelta = delta;
            cmd.resultCode = IOrderBook.processCommand(orderBook, cmd);
            if (delta.isEmpty()) {
                cmd.marketDataDelta = null;
            } else {
                delta.previousUpdateSeq = orderBook.advanceL2UpdateSeq(seq);
            }
        }

        final boolean order = cmd.command != OrderCommandType.ORDER_BOOK_REQUEST;
        final boolean success = cmd.resultCode == CommandResultCode.SUCCESS;
        if (order && success && (cfgSendL2ForEveryCmd || (cmd.serviceFlags & 1) != 0)) {
            cmd.marketData = orderBook.getL2MarketDataSnapshot(cfgL2RefreshDepth);
        }

        // Queries are not journaled. A move that discovers an expired order removes it.
        if (order && cfgMarginTradingEnabled && (success || cmd.resultCode == CommandResultCode.MATCHING_ORDER_EXPIRED)) {
            if (orderBook.getSymbolSpec().type != SymbolType.CURRENCY_EXCHANGE_PAIR
                    && (cmd.serviceFlags & OrderCommand.LEGACY_L2_REPLAY) == 0) {
                orderBook.copyBestPrices(cmd);
            } else if (cmd.marketData != null) {
                // Preserve sampled cache entries for spot symbols and pre-upgrade journals.
                cmd.setRiskPrices(cmd.marketData);
            }
        }

        if (cmd.marketData != null) {
            cmd.marketData.timestamp = cmd.timestamp;
            cmd.marketData.referenceSeq = seq;
        }
    }

    @Override
    public void writeMarshallable(BytesOut bytes) {
        bytes.writeInt(shardId).writeLong(shardMask);
        binaryCommandsProcessor.writeMarshallable(bytes);

        // write orderBooks
        SerializationUtils.marshallIntHashMap(orderBooks, bytes);
    }

    private record DeserializedData(BinaryCommandsProcessor binaryCommandsProcessor,
                                    IntObjectHashMap<IOrderBook> orderBooks) {
    }

    public BinaryCommandsProcessor getBinaryCommandsProcessor() {
        return this.binaryCommandsProcessor;
    }

    public IntObjectHashMap<IOrderBook> getOrderBooks() {
        return this.orderBooks;
    }

    public IOrderBook.OrderBookFactory getOrderBookFactory() {
        return this.orderBookFactory;
    }

    public OrderBookEventsHelper getEventsHelper() {
        return this.eventsHelper;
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

    public OrdersProcessingConfiguration getOrdersProcCfg() {
        return this.ordersProcCfg;
    }

    public boolean isCfgMarginTradingEnabled() {
        return this.cfgMarginTradingEnabled;
    }

    public boolean isCfgSendL2ForEveryCmd() {
        return this.cfgSendL2ForEveryCmd;
    }

    public int getCfgL2RefreshDepth() {
        return this.cfgL2RefreshDepth;
    }

    public ISerializationProcessor getSerializationProcessor() {
        return this.serializationProcessor;
    }

    public LoggingConfiguration getLoggingCfg() {
        return this.loggingCfg;
    }

    public boolean isLogDebug() {
        return this.logDebug;
    }
}
