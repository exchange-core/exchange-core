/*
 * Copyright 2019-2026 Maksim Zheravin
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

import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.journaling.DiskSerializationProcessor;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.tests.util.PersistenceTestsModule;
import exchange.core2.tests.util.TestDataParameters;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;

import static exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration.LZ4_FAST;

/** The persistence benchmark path on a small workload, with the snapshot in an isolated directory. */
class PersistenceBalancesIntegrationTest {

    @Test
    @Timeout(120)
    void restoredRunEndsWithTheSameBalancesAsTheOriginalRun(@TempDir final Path directory) throws Exception {
        final DiskSerializationProcessorConfiguration disk = DiskSerializationProcessorConfiguration.builder()
                .storageFolder(directory.toString())
                .snapshotLz4CompressorFactory(LZ4_FAST)
                .journalFileMaxSize(2L * 1024 * 1024)
                .journalBufferSize(64 * 1024)
                .journalBatchCompressThreshold(2048)
                .journalLz4CompressorFactory(LZ4_FAST)
                .build();
        final SerializationConfiguration serialization = SerializationConfiguration.builder()
                .enableJournaling(false)
                .serializationProcessorFactory(exchangeCfg -> new DiskSerializationProcessor(exchangeCfg, disk))
                .build();

        PersistenceTestsModule.persistenceTestImpl(
                PerformanceConfiguration.DEFAULT,
                TestDataParameters.singlePairExchangeBuilder()
                        .totalTransactionsNumber(10_000)
                        .targetOrderBookOrdersTotal(100)
                        .numAccounts(200)
                        .build(),
                1,
                serialization);
    }
}
