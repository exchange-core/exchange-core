package exchange.core2.tests.integration;

import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiPlaceOrder;
import exchange.core2.core.common.config.PerformanceConfiguration;
import exchange.core2.tests.util.ExchangeTestContainer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import static exchange.core2.core.common.cmd.CommandResultCode.RISK_ASK_PRICE_LOWER_THAN_FEE;
import static exchange.core2.core.common.cmd.CommandResultCode.RISK_INVALID_RESERVE_BID_PRICE;
import static exchange.core2.core.common.cmd.CommandResultCode.RISK_NSF;
import static exchange.core2.core.common.cmd.CommandResultCode.SUCCESS;
import static exchange.core2.tests.util.TestConstants.CURRENECY_LTC;
import static exchange.core2.tests.util.TestConstants.CURRENECY_XBT;
import static exchange.core2.tests.util.TestConstants.SYMBOLSPECFEE_XBT_LTC;
import static exchange.core2.tests.util.TestConstants.SYMBOL_EXCHANGE_FEE;
import static exchange.core2.tests.util.TestConstants.UID_1;
import static exchange.core2.tests.util.TestConstants.UID_2;
import static exchange.core2.tests.util.TestConstants.orderIdOf;
import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * A malformed reserve price (or an ASK price below the fee) must surface its
 * specific result code instead of being masked as RISK_NSF, while a genuine
 * lack of funds still returns RISK_NSF. See issue #249.
 */
class ReservePriceRiskResultTest {

    private static final long FUNDS = 1_000_000_000L;

    private static ApiPlaceOrder bid(long orderId, OrderType type, long price, long reservePrice) {
        return ApiPlaceOrder.builder()
                .uid(UID_1).symbol(SYMBOL_EXCHANGE_FEE).orderId(orderIdOf(orderId))
                .action(OrderAction.BID).orderType(type).price(price)
                .reservePrice(reservePrice).size(1).build();
    }

    @Test
    @Timeout(30)
    void invalidReservePriceIsNotMaskedAsNsf() throws Exception {
        try (ExchangeTestContainer container = ExchangeTestContainer.create(
                PerformanceConfiguration.baseBuilder().build())) {
            container.addSymbol(SYMBOLSPECFEE_XBT_LTC);
            container.createUserWithMoney(UID_1, CURRENECY_LTC, FUNDS);
            container.createUserWithMoney(UID_2, CURRENECY_XBT, FUNDS);

            // reserve below the limit price: specific error, balance and book untouched
            container.submitCommandSync(bid(99, OrderType.GTC, 100, 99),
                    RISK_INVALID_RESERVE_BID_PRICE);
            assertEquals(FUNDS, container.getUserProfile(UID_1).getAccounts().get(CURRENECY_LTC));
            assertEquals(0, container.requestCurrentOrderBook(SYMBOL_EXCHANGE_FEE).bidSize);

            // budget BID requires reserve == price, in either direction
            container.submitCommandSync(bid(100, OrderType.FOK_BUDGET, 100, 99),
                    RISK_INVALID_RESERVE_BID_PRICE);
            container.submitCommandSync(bid(101, OrderType.FOK_BUDGET, 100, 101),
                    RISK_INVALID_RESERVE_BID_PRICE);
            assertEquals(FUNDS, container.getUserProfile(UID_1).getAccounts().get(CURRENECY_LTC));

            // reserve equal to / above the limit price is accepted
            container.submitCommandSync(bid(102, OrderType.GTC, 100, 100), SUCCESS);
            container.submitCommandSync(bid(103, OrderType.GTC, 100, 101), SUCCESS);

            // ASK priced below the fee surfaces its specific code too
            container.submitCommandSync(ApiPlaceOrder.builder()
                            .uid(UID_2).symbol(SYMBOL_EXCHANGE_FEE).orderId(orderIdOf(104))
                            .action(OrderAction.ASK).orderType(OrderType.GTC).price(0)
                            .size(1).build(),
                    RISK_ASK_PRICE_LOWER_THAN_FEE);

            // a genuine lack of funds still returns RISK_NSF
            container.submitCommandSync(bid(105, OrderType.GTC, 10_000_000, 10_000_000),
                    RISK_NSF);
        }
    }
}
