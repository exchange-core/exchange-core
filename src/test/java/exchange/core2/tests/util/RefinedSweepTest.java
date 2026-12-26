package exchange.core2.tests.util;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

public final class RefinedSweepTest {

    private static List<Integer> measured(final Set<Integer> bad, final int... grid) {
        final List<Integer> rates = new ArrayList<>();
        final boolean allGood = LatencyTestsModule.refinedSweep(grid, 1, rate -> {
            rates.add(rate);
            return !bad.contains(rate);
        });
        assertEquals(rates.stream().noneMatch(bad::contains), allGood);
        return rates;
    }

    @Test
    public void shouldMeasureOnlyTheGridWithoutBadRates() {
        assertEquals(List.of(4, 8, 12), measured(Set.of(), 4, 8, 12));
    }

    @Test
    public void shouldRefineBelowTheFirstBadRateAndStopAfterTwoInARow() {
        assertEquals(List.of(4, 8, 5, 6, 7, 12), measured(Set.of(8, 12, 16), 4, 8, 12, 16));
    }

    @Test
    public void shouldGoOnAfterASingleStall() {
        assertEquals(List.of(4, 8, 5, 6, 7, 12, 16, 13, 14, 15, 20),
                measured(Set.of(8, 16, 20), 4, 8, 12, 16, 20, 24));
    }

    @Test
    public void shouldNotRefineBelowTheFirstRate() {
        assertEquals(List.of(4, 8, 12), measured(Set.of(4), 4, 8, 12));
    }
}
