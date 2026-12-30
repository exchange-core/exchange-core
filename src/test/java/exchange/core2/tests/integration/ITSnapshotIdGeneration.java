/*
 * Copyright 2026 Maksim Zheravin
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
package exchange.core2.tests.integration;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.ApiCommand;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import static exchange.core2.core.common.OrderAction.ASK;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ITSnapshotIdGeneration {

    @Test
    @Timeout(30)
    void repeatedAutoRestartGeneratesIncreasingSnapshotIds(@TempDir Path dir) throws Exception {
        final String exchangeId = "AUTO3";
        final ExchangeCore first = createCore(dir, InitialStateConfiguration.cleanStartJournaling(exchangeId));
        final long firstId;
        try {
            final ExchangeApi api = first.getApi();
            initTrading(api);
            submit(api, order(1, UID_1, 1700, 2));
            final ApiPersistState firstSnapshot = ApiPersistState.builder().build();
            submit(api, firstSnapshot);
            firstId = firstSnapshot.dumpId;
            assertTrue(firstId > 0);
        } finally {
            first.shutdown(10, TimeUnit.SECONDS);
        }

        final ExchangeCore second = createCore(dir, InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, firstId, 0));
        final long secondId;
        try {
            final ExchangeApi api = second.getApi();
            submit(api, order(2, UID_2, 1600, 1));
            final ApiPersistState secondSnapshot = ApiPersistState.builder().build();
            submit(api, secondSnapshot);
            secondId = secondSnapshot.dumpId;
            assertTrue(secondId > firstId);
        } finally {
            second.shutdown(10, TimeUnit.SECONDS);
        }

        final ExchangeCore third = createCore(dir, InitialStateConfiguration.lastKnownStateFromJournal(exchangeId, secondId, 0));
        try {
            final ExchangeApi api = third.getApi();
            final ApiPersistState thirdSnapshot = ApiPersistState.builder().build();
            submit(api, thirdSnapshot);
            assertTrue(thirdSnapshot.dumpId > secondId);
        } finally {
            third.shutdown(10, TimeUnit.SECONDS);
        }
    }

    private static ExchangeCore createCore(Path dir, InitialStateConfiguration initialState) {
        final DiskSerializationProcessorConfiguration defaults =
                DiskSerializationProcessorConfiguration.createDefaultConfig();
        final DiskSerializationProcessorConfiguration diskConfig = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(dir.toString())
                .snapshotLz4CompressorFactory(defaults.getSnapshotLz4CompressorFactory())
                .journalFileMaxSize(defaults.getJournalFileMaxSize())
                .journalBufferSize(defaults.getJournalBufferSize())
                .journalBatchCompressThreshold(defaults.getJournalBatchCompressThreshold())
                .journalLz4CompressorFactory(defaults.getJournalLz4CompressorFactory())
                .build();
        final SerializationConfiguration serialization = SerializationConfiguration.builder()
                .enableJournaling(true)
                .serializationProcessorFactory(cfg -> new DiskSerializationProcessor(cfg, diskConfig))
                .build();
        final ExchangeConfiguration exchangeConfiguration = ExchangeConfiguration.defaultBuilder()
                .initStateCfg(initialState)
                .performanceCfg(PerformanceConfiguration.baseBuilder().build())
                .serializationCfg(serialization)
                .build();
        final ExchangeCore core = ExchangeCore.builder()
                .resultsConsumer((cmd, seq) -> {})
                .exchangeConfiguration(exchangeConfiguration)
                .build();
        core.startup();
        return core;
    }

    private static void initTrading(ExchangeApi api) throws Exception {
        assertEquals(SUCCESS, api.submitBinaryDataAsync(new BatchAddSymbolsCommand(SYMBOLSPEC_EUR_USD))
                .get(5, TimeUnit.SECONDS));
        for (final var uid : List.of(UID_1, UID_2)) {
            submit(api, new ApiAddUser(uid));
            submit(api, new ApiAdjustUserBalance(uid, CURRENECY_USD, 100_000, 1));
        }
    }

    private static ApiCommand order(long id, UUID uid, long price, long size) {
        return ApiPlaceOrder.builder()
                .symbol(SYMBOL_MARGIN)
                .uid(uid)
                .orderId(orderIdOf(id))
                .action(ASK)
                .orderType(OrderType.GTC)
                .price(price)
                .size(size)
                .build();
    }

    private static void submit(ExchangeApi api, ApiCommand command) throws Exception {
        assertEquals(SUCCESS, api.submitCommandAsync(command).get(5, TimeUnit.SECONDS));
    }
}
