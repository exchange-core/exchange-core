/*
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
package exchange.core2.core.common;

import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import net.openhft.chronicle.bytes.Bytes;
import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CoreSymbolSpecificationTest {

    private static CoreSymbolSpecification specification() {
        return new CoreSymbolSpecification(1, SymbolType.FUTURES_CONTRACT, 2, 3,
                100L, 10L, 7L, 5L, 200L, 300L);
    }

    @Test
    void equalSpecificationsHaveEqualHashCodes() {
        final var first = specification();
        final var second = specification();

        assertNotSame(first, second);
        assertEquals(first, second);
        assertEquals(first.stateHash(), second.stateHash());
        assertEquals(first.hashCode(), second.hashCode());
        assertTrue(new HashSet<>(Set.of(first)).contains(second));
    }

    @Test
    void equalBatchCommandsHaveEqualHashCodes() {
        final var first = new BatchAddSymbolsCommand(specification());
        final var second = new BatchAddSymbolsCommand(specification());

        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());
        assertTrue(new HashSet<>(Set.of(first)).contains(second));
    }

    @Test
    void marshallingPreservesEqualityAndHashCode() {
        final var original = specification();
        final var bytes = Bytes.allocateElasticOnHeap();
        try {
            original.writeMarshallable(bytes);
            final var restored = new CoreSymbolSpecification(bytes);
            assertEquals(original, restored);
            assertEquals(original.stateHash(), restored.stateHash());
            assertEquals(original.hashCode(), restored.hashCode());
        } finally {
            bytes.releaseLast();
        }
    }
}
