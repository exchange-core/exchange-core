package exchange.core2.core.common;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;

class MatcherTradeEventTest {

    @Test
    void samePriceAndSizeDoNotMakeRejectAndReduceEquivalent() {
        final var reduce = MatcherTradeEvent.builder()
                .eventType(MatcherEventType.REDUCE).price(100).size(2).activeOrderCompleted(true).build();
        final var reject = reduce.copy();
        reject.eventType = MatcherEventType.REJECT;

        assertNotEquals(reduce, reject);
        assertEquals(2, new HashSet<>(List.of(reduce, reject)).size());
    }

    @Test
    void comparesAndHashesLongChainsIncludingTheirTail() {
        final var first = MatcherTradeEvent.createEventChain(50_000);
        final var second = MatcherTradeEvent.createEventChain(50_000);
        assertNotEquals(first, second.nextEvent);

        final var tail = second.findTail();
        first.findTail().eventType = MatcherEventType.TRADE;
        tail.eventType = MatcherEventType.TRADE;

        assertEquals(first, second);
        assertEquals(first.hashCode(), second.hashCode());
        assertEquals(50_000, first.getChainSize());

        tail.eventType = MatcherEventType.EXPIRE;
        assertNotEquals(first, second);
        tail.eventType = MatcherEventType.TRADE;
        tail.matchedOrderFees = OrderFees.of(2, 1);
        assertNotEquals(first, second);
    }
}
