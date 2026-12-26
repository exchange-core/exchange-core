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
package exchange.core2.core.pipeline;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;

public final class MatchingReleaseIntervalTest {

    @Test
    public void shouldReleaseAQuarterOfAShortGroup() {
        assertEquals(1, RevelatorExchangePipeline.matchingReleaseEvery(1));
        assertEquals(1, RevelatorExchangePipeline.matchingReleaseEvery(4));
        assertEquals(64, RevelatorExchangePipeline.matchingReleaseEvery(256));
        assertEquals(127, RevelatorExchangePipeline.matchingReleaseEvery(511));
    }

    @Test
    public void shouldRelease256CommandsOfALongGroup() {
        assertEquals(256, RevelatorExchangePipeline.matchingReleaseEvery(512));
        assertEquals(256, RevelatorExchangePipeline.matchingReleaseEvery(1024));
        assertEquals(256, RevelatorExchangePipeline.matchingReleaseEvery(4096));
    }
}
