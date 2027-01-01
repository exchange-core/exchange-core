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
package exchange.core2.tests.examples;

import exchange.core2.core.ExchangeApi;
import exchange.core2.core.ExchangeCore;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiResumeUser;
import exchange.core2.core.common.api.ApiSuspendUser;
import exchange.core2.core.common.api.reports.ReportQuery;
import exchange.core2.core.common.api.reports.ReportResult;
import exchange.core2.core.common.api.reports.StateHashReportQuery;
import exchange.core2.core.common.config.ExchangeConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.PipelineType;
import exchange.core2.core.common.config.ReportsQueriesConfiguration;
import exchange.core2.core.processors.MatchingEngineRouter;
import exchange.core2.core.processors.RiskEngine;
import exchange.core2.tests.util.TestConstants;
import net.openhft.chronicle.bytes.BytesIn;
import net.openhft.chronicle.bytes.BytesOut;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

import java.util.Arrays;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.MATCHING_ORDER_BOOKS;
import static exchange.core2.core.common.api.reports.StateHashReportResult.SubmoduleType.RISK_USER_PROFILE_SERVICE;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static java.util.concurrent.TimeUnit.SECONDS;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.DynamicTest.dynamicTest;

public class ITCustomReportExample {

    // Custom report codes belong to the application, not the built-in registry.
    private static final int PROFILE_COUNTS_CODE = 90_002;

    @TestFactory
    Stream<DynamicTest> customReportExample() {
        return Arrays.stream(PipelineType.values())
                .map(pipeline -> dynamicTest(pipeline.name(), () -> runExample(pipeline)));
    }

    private static void runExample(final PipelineType pipeline) throws Exception {

        final var reports = ReportsQueriesConfiguration.createStandardConfig(
                Map.of(PROFILE_COUNTS_CODE, UserProfileCountsQuery.class));
        final var performance = PerformanceConfiguration.baseBuilder()
                .riskEnginesNum(3)
                .matchingEnginesNum(2)
                .pipelineType(pipeline)
                .build();
        final var configuration = ExchangeConfiguration.defaultBuilder()
                .reportsQueriesCfg(reports)
                .performanceCfg(performance)
                .build();

        final var core = ExchangeCore.builder()
                .exchangeConfiguration(configuration)
                .resultsConsumer((cmd, seq) -> {})
                .build();
        core.startup();

        try {
            final ExchangeApi api = core.getApi();
            int transferId = 1;

            assertEquals(new UserProfileCounts(0, 0),
                    api.processReport(new UserProfileCountsQuery(), transferId++).get(5, SECONDS));

            for (int i = 1; i <= 10; i++) {
                assertEquals(SUCCESS, api.submitCommandAsync(ApiAddUser.builder()
                        .uid(TestConstants.uidOf(i)).build()).get(5, SECONDS));
            }
            assertEquals(new UserProfileCounts(10, 0),
                    api.processReport(new UserProfileCountsQuery(), transferId++).get(5, SECONDS));

            assertEquals(SUCCESS, api.submitCommandAsync(ApiSuspendUser.builder()
                    .uid(TestConstants.uidOf(1)).build()).get(5, SECONDS));
            // Suspending a user with empty balances removes the profile from memory.
            assertEquals(new UserProfileCounts(9, 0),
                    api.processReport(new UserProfileCountsQuery(), transferId++).get(5, SECONDS));

            assertEquals(SUCCESS, api.submitCommandAsync(ApiResumeUser.builder()
                    .uid(TestConstants.uidOf(1)).build()).get(5, SECONDS));
            assertEquals(new UserProfileCounts(10, 0),
                    api.processReport(new UserProfileCountsQuery(), transferId++).get(5, SECONDS));

            // Registration extends the standard registry: built-in reports still run on every shard.
            final var hashes = api.processReport(new StateHashReportQuery(), transferId).get(5, SECONDS).getHashCodes();
            assertEquals(3, hashes.keySet().stream().filter(k -> k.submodule == RISK_USER_PROFILE_SERVICE).count());
            assertEquals(2, hashes.keySet().stream().filter(k -> k.submodule == MATCHING_ORDER_BOOKS).count());
            assertFalse(ReportsQueriesConfiguration.DEFAULT.getReportConstructors().containsKey(PROFILE_COUNTS_CODE));
        } finally {
            core.shutdown(5, SECONDS);
        }
    }

    public static final class UserProfileCountsQuery implements ReportQuery<UserProfileCounts> {

        public UserProfileCountsQuery() {
        }

        // Required by createStandardConfig for deserialization; this query has no parameters.
        public UserProfileCountsQuery(final BytesIn bytes) {
        }

        @Override
        public int getReportTypeCode() {
            return PROFILE_COUNTS_CODE;
        }

        @Override
        public void writeMarshallable(final BytesOut bytes) {
            // No query parameters to encode.
        }

        @Override
        public Optional<UserProfileCounts> process(final MatchingEngineRouter matchingEngine) {
            return Optional.empty();
        }

        @Override
        public Optional<UserProfileCounts> process(final RiskEngine riskEngine) {
            final long[] counts = new long[2];
            riskEngine.getUserProfileService().getUserProfiles().forEach((hi, lo, profile) -> {
                switch (profile.userStatus) {
                    case ACTIVE -> counts[0]++;
                    case SUSPENDED -> counts[1]++;
                }
            });
            return Optional.of(new UserProfileCounts(counts[0], counts[1]));
        }

        @Override
        public UserProfileCounts createResult(final Stream<BytesIn> sections) {
            // Decode and sum the independent results returned by all risk shards.
            return sections
                    .map(bytes -> new UserProfileCounts(bytes.readLong(), bytes.readLong()))
                    .reduce(new UserProfileCounts(0, 0),
                            (a, b) -> new UserProfileCounts(a.active() + b.active(), a.suspended() + b.suspended()));
        }
    }

    public record UserProfileCounts(long active, long suspended) implements ReportResult {

        @Override
        public void writeMarshallable(final BytesOut bytes) {
            bytes.writeLong(active);
            bytes.writeLong(suspended);
        }
    }
}
