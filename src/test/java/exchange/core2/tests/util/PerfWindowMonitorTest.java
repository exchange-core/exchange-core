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
package exchange.core2.tests.util;

import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class PerfWindowMonitorTest {

    private static final Logger log = LoggerFactory.getLogger(PerfWindowMonitorTest.class);

    private static volatile Object sink;

    @Test
    void countsBytesAllocatedInTheWindow() {
        final PerfWindowMonitor window = PerfWindowMonitor.start();
        for (int i = 0; i < 1000; i++) {
            sink = new byte[10_000];
        }
        final PerfWindowMonitor.Result result = window.stop(1000);

        assertTrue(result.allocationMeasured());
        assertTrue(result.allocatedBytes() >= 10_000_000L, () -> "allocated " + result.allocatedBytes());
        assertTrue(result.bytesPerCommand() >= 10_000.0, () -> "per command " + result.bytesPerCommand());
        assertTrue(result.toString().contains("B/cmd"), result::toString);
    }

    @Test
    void reportsCollectionInTheWindowAndFailsOnlyInStrictMode() {
        final PerfWindowMonitor window = PerfWindowMonitor.start();
        System.gc();
        final PerfWindowMonitor.Result result = window.stop(1);

        assertTrue(result.collections() > 0, result::toString);
        assertFalse(result.gcDetail().isEmpty());
        assertTrue(result.toString().startsWith("gc " + result.collections() + " ("), result::toString);
        assertDoesNotThrow(() -> result.check(log, "test window", false));
        final IllegalStateException ex = assertThrows(IllegalStateException.class, () -> result.check(log, "test window", true));
        assertTrue(ex.getMessage().contains("test window"), ex::getMessage);
    }

    @Test
    void windowWithoutCollectionPasses() {
        final PerfWindowMonitor.Result result = PerfWindowMonitor.start().stop(0);

        assertEquals(0, result.collections(), result::toString);
        assertEquals(0.0, result.bytesPerCommand());
        assertTrue(result.toString().startsWith("gc 0"), result::toString);
        assertDoesNotThrow(() -> result.check(log, "empty window", true));
    }
}
