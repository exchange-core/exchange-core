package exchange.core2.tests.integration;

import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiCancelOrder;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.api.reports.SingleUserReportResult;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.eclipse.collections.impl.map.mutable.primitive.IntLongHashMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.CURRENECY_ETH;
import static exchange.core2.tests.util.TestConstants.CURRENECY_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPEC_ETH_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOL_EXCHANGE;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.UID_2;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static org.junit.jupiter.api.Assertions.assertEquals;

class SingleUserReportOrderHoldsTest {

    private static IntLongHashMap holds(SingleUserReportResult report) {
        return report.calculateOrderHolds(symbol -> symbol == SYMBOL_EXCHANGE ? SYMBOLSPEC_ETH_XBT : null);
    }

    @Test
    @Timeout(30)
    void holdsMatchAggregateOrderBalancesAndAreReleasedOnCancel() throws Exception {
        try (ExchangeTestContainer container = ExchangeTestContainer.create(
                PerformanceConfiguration.baseBuilder().matchingEnginesNum(2).riskEnginesNum(3).build())) {
            container.addSymbol(SYMBOLSPEC_ETH_XBT);
            container.createUserWithMoney(UID_1, CURRENECY_XBT, 100_000L);
            container.createUserWithMoney(UID_2, CURRENECY_ETH, 1_000_000L);

            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_1).symbol(SYMBOL_EXCHANGE).orderId(orderIdOf(1))
                    .action(OrderAction.BID).orderType(OrderType.GTC).price(100).reservePrice(110).size(5)
                    .orderTakerFee(3).orderMakerFee(7).build(), SUCCESS);
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_2).symbol(SYMBOL_EXCHANGE).orderId(orderIdOf(2))
                    .action(OrderAction.ASK).orderType(OrderType.IOC).price(100).size(2).build(), SUCCESS);
            container.submitCommandSync(ApiPlaceOrder.builder()
                    .uid(UID_2).symbol(SYMBOL_EXCHANGE).orderId(orderIdOf(3))
                    .action(OrderAction.ASK).orderType(OrderType.GTC).price(120).size(2).build(), SUCCESS);

            final SingleUserReportResult first = container.getUserProfile(UID_1);
            final SingleUserReportResult second = container.getUserProfile(UID_2);
            final IntLongHashMap firstHolds = holds(first);
            final IntLongHashMap secondHolds = holds(second);

            assertEquals(IntLongHashMap.newWithKeysValues(CURRENECY_XBT, 3_321L), firstHolds);
            assertEquals(IntLongHashMap.newWithKeysValues(CURRENECY_ETH, 200_000L), secondHolds);

            final IntLongHashMap total = new IntLongHashMap(firstHolds);
            secondHolds.forEachKeyValue(total::addToValue);
            assertEquals(container.totalBalanceReport().getOrdersBalances(), total);

            // reading the helper leaves the report intact
            assertEquals(container.getUserProfile(UID_1), first);
            assertEquals(firstHolds, holds(first));

            container.submitCommandSync(ApiCancelOrder.builder()
                    .uid(UID_1).symbol(SYMBOL_EXCHANGE).orderId(orderIdOf(1)).build(), SUCCESS);

            assertEquals(new IntLongHashMap(), holds(container.getUserProfile(UID_1)));
        }
    }
}
