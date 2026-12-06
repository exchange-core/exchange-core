/*
 * Copyright 2019 Maksim Zheravin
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
package exchange.core2.core.common;

public enum MatcherEventType {

    // Trade event
    // Can be triggered by place ORDER or for MOVE order command.
    TRADE,

    // Reject event
    // Can happen only when MARKET order has to be rejected by Matcher Engine due lack of liquidity
    // That basically means no ASK (or BID) orders left in the order book for any price.
    // Before being rejected active order can be partially filled.
    REJECT,

    // After cancel/reduce order - risk engine should unlock deposit accordingly
    REDUCE,

    // Custom binary data attached
    BINARY_EVENT,

    // A resting GTC order (matchedOrder* fields) had expired and was cancelled when matching reached it.
    // Settled by the owner of that order: its side is opposite to the command's action.
    EXPIRE
}
