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

import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.UserStatus;
import exchange.core2.core.common.api.ApiAddUser;
import exchange.core2.core.common.api.ApiAdjustUserBalance;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.reports.StateHashReportQuery;
import exchange.core2.core.common.api.reports.StateHashReportResult;
import exchange.core2.core.common.config.InitialStateConfiguration;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.core.common.config.SerializationConfiguration;
import exchange.core2.core.processors.journaling.DiskSerializationProcessorConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.*;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

final class ITStateHashAcrossJvms {

    @Test
    void snapshotAndJournalRecoveryPreservesStateHashInAnotherJvm(@TempDir Path dir) throws Exception {
        Files.createDirectory(dir.resolve(DiskSerializationProcessorConfiguration.DEFAULT_FOLDER));
        final String original = runInNewJvm(dir, "write");
        final String recovered = runInNewJvm(dir, "recover");
        assertEquals(original, recovered);
    }

    private static String runInNewJvm(Path dir, String mode) throws Exception {
        final var command = new ArrayList<String>();
        command.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
        // Reuse the module access flags required by Chronicle without inheriting agents or debugger options.
        ManagementFactory.getRuntimeMXBean().getInputArguments().stream()
                .filter(arg -> arg.startsWith("--add-opens=") || arg.startsWith("--add-exports=")
                        || arg.startsWith("--enable-native-access="))
                .forEach(command::add);
        command.addAll(List.of("-Dchronicle.analytics.disable=true", "-cp",
                System.getProperty("surefire.test.class.path", System.getProperty("java.class.path")),
                ITStateHashAcrossJvms.class.getName(), mode));

        final Path log = dir.resolve(mode + ".log");
        final Process child = new ProcessBuilder(command).directory(dir.toFile())
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            assertTrue(child.waitFor(30, TimeUnit.SECONDS), mode + " JVM timed out");
            assertEquals(0, child.exitValue(), Files.readString(log));
            return Files.readString(dir.resolve(mode + ".txt"));
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly().waitFor(5, TimeUnit.SECONDS);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        final boolean recover = args[0].equals("recover");
        if (recover) {
            // Identical JVM startups can assign identical identity hashes. Force a different first use.
            System.identityHashCode(UserStatus.ACTIVE);
            System.identityHashCode(OrderAction.ASK);
            System.identityHashCode(StateHashReportResult.SubmoduleType.MATCHING_ORDER_BOOKS);
        }

        final var initial = recover
                ? InitialStateConfiguration.lastKnownStateFromJournal("HASH", 1, 0)
                : InitialStateConfiguration.cleanStartJournaling("HASH");
        final var config = PerformanceConfiguration.baseBuilder().riskEnginesNum(2).matchingEnginesNum(2).build();
        try (var exchange = ExchangeTestContainer.create(config, initial, SerializationConfiguration.DISK_JOURNALING)) {
            if (!recover) {
                populateExchange(exchange);
            }

            final var book = exchange.requestCurrentOrderBook(SYMBOL_MARGIN);
            assertEquals(1700, book.askPrices[0]);
            assertEquals(1600, book.bidPrices[0]);
            final var report = exchange.getApi().processReport(new StateHashReportQuery(), 1).join();
            assertEquals(2 * StateHashReportResult.SubmoduleType.values().length, report.getHashCodes().size());
            final var lines = new ArrayList<String>();
            report.getHashCodes().forEach((key, hash) -> lines.add(key.submodule + "/" + key.moduleId + "=" + hash));
            lines.add("stateHash=" + report.getStateHash());
            Files.write(Path.of(args[0] + ".txt"), lines);
        }
    }

    private static void populateExchange(ExchangeTestContainer exchange) {
        exchange.addSymbol(SYMBOLSPEC_EUR_USD);
        for (var uid : List.of(UID_1, UID_2)) {
            exchange.submitCommandSync(new ApiAddUser(uid), SUCCESS);
            exchange.submitCommandSync(new ApiAdjustUserBalance(uid, CURRENECY_USD, 100_000, 1), SUCCESS);
        }
        exchange.submitCommandSync(ApiPlaceOrder.builder().symbol(SYMBOL_MARGIN).uid(UID_1)
                .orderId(orderIdOf(1)).action(OrderAction.ASK).orderType(OrderType.GTC)
                .price(1700).size(2).build(), SUCCESS);
        exchange.submitCommandSync(ApiPersistState.builder().dumpId(1).build(), SUCCESS);
        exchange.submitCommandSync(ApiPlaceOrder.builder().symbol(SYMBOL_MARGIN).uid(UID_2)
                .orderId(orderIdOf(2)).action(OrderAction.BID).orderType(OrderType.GTC)
                .price(1600).size(1).build(), SUCCESS);
    }
}
