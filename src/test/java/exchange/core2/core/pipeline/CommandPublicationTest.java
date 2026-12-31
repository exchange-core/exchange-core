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
package exchange.core2.core.pipeline;

import com.lmax.disruptor.RingBuffer;
import exchange.core2.core.ExchangeApi;
import exchange.core2.core.common.OrderAction;
import exchange.core2.core.common.OrderType;
import exchange.core2.core.common.api.ApiBinaryDataCommand;
import exchange.core2.core.common.api.ApiPersistState;
import exchange.core2.core.common.api.binary.BatchAddSymbolsCommand;
import exchange.core2.core.common.cmd.CommandResultCode;
import exchange.core2.core.common.cmd.OrderCommand;
import exchange.core2.core.common.cmd.OrderCommandType;
import net.jpountz.lz4.LZ4Factory;
import org.agrona.collections.LongLongConsumer;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.function.ObjLongConsumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CommandPublicationTest {

    @Test
    void asyncBinaryCommandsAssignAnIdPerSubmissionWhenOmitted() {
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 8);
        final var api = new ExchangeApi(ring, LZ4Factory.fastestJavaInstance().fastCompressor());
        final var command = ApiBinaryDataCommand.builder().data(new BatchAddSymbolsCommand(List.of())).build();

        // A generated ID can itself be zero, so check for a fixed ID across submissions.
        final var ids = new HashSet<Integer>();
        for (int i = 0; i < 3; i++) {
            api.submitCommandAsync(command);
            ids.add(ring.get(ring.getCursor()).userCookie);
        }
        assertTrue(ids.size() > 1);
    }

    @Test
    void asyncBinaryCommandsPreserveExplicitZero() {
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 8);
        final var api = new ExchangeApi(ring, LZ4Factory.fastestJavaInstance().fastCompressor());
        final var payload = new BatchAddSymbolsCommand(List.of());
        for (var command : List.of(new ApiBinaryDataCommand(0, payload),
                ApiBinaryDataCommand.builder().data(payload).transferId(0).build())) {
            api.submitCommandAsync(command);
            assertEquals(0, ring.get(ring.getCursor()).userCookie);
        }
    }

    @Test
    void asyncBinaryCommandsKeepTheirTransferIdsAndCompleteBySequence() {
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 8);
        final var api = new ExchangeApi(ring, LZ4Factory.fastestJavaInstance().fastCompressor());
        final var payload = new BatchAddSymbolsCommand(List.of());
        final var first = api.submitCommandAsync(new ApiBinaryDataCommand(42, payload));
        final long firstSeq = ring.getCursor();
        final var second = api.submitCommandAsync(new ApiBinaryDataCommand(Integer.MIN_VALUE, payload));
        final long secondSeq = ring.getCursor();
        assertEquals(42, ring.get(firstSeq).userCookie);
        assertEquals(Integer.MIN_VALUE, ring.get(secondSeq).userCookie);

        ring.get(secondSeq).resultCode = CommandResultCode.BINARY_COMMAND_FAILED;
        api.processResult(secondSeq, ring.get(secondSeq));
        ring.get(firstSeq).resultCode = CommandResultCode.SUCCESS;
        api.processResult(firstSeq, ring.get(firstSeq));
        assertEquals(CommandResultCode.SUCCESS, first.getNow(null));
        assertEquals(CommandResultCode.BINARY_COMMAND_FAILED, second.getNow(null));
    }

    @Test
    void failedTranslationCannotExecuteThePreviousContentsOfAWrappedSlot() {
        for (boolean single : new boolean[]{false, true}) {
            final RingBuffer<OrderCommand> ring = single
                    ? RingBuffer.createSingleProducer(OrderCommand::new, 2)
                    : RingBuffer.createMultiProducer(OrderCommand::new, 2);
            final var publisher = new DisruptorCommandPublisher(ring, single);
            publisher.publish((cmd, type) -> cmd.command = type, OrderCommandType.RESET);
            publisher.publish((cmd, seq) -> cmd.command = OrderCommandType.ADD_USER);
            final var failure = new IllegalArgumentException("invalid command");
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                    () -> publisher.publish((cmd, arg) -> { throw arg; }, failure)));
            assertEquals(2, ring.getCursor());
            assertEquals(OrderCommandType.NOP, ring.get(2).command);
            assertThrows(IllegalArgumentException.class, () -> publisher.publish((cmd, seq) -> {
                cmd.command = OrderCommandType.PLACE_ORDER;
                throw failure;
            }));
            assertEquals(OrderCommandType.NOP, ring.get(3).command);
            assertEquals(4, publisher.publish((cmd, type) -> cmd.command = type, OrderCommandType.NOP));
        }
    }

    @Test
    void nestedPublicationsWaitForTheSingleProducerToFinishTranslating() {
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 4);
        final var publisher = new DisruptorCommandPublisher(ring, true);
        publisher.publish((cmd, seq) -> {
            assertEquals(0, seq);
            assertEquals(1, publisher.publish((inner, type) -> inner.command = type, OrderCommandType.ADD_USER));
            publisher.publishBatch(2, (inner, s, i) -> inner.command = OrderCommandType.RESET, (low, high) -> {
                assertEquals(2, low);
                assertEquals(3, high);
            });
            assertEquals(-1, ring.getCursor());
            cmd.command = OrderCommandType.NOP;
        });
        assertEquals(3, ring.getCursor());
        assertEquals(OrderCommandType.NOP, ring.get(0).command);
        assertEquals(OrderCommandType.ADD_USER, ring.get(1).command);
        assertEquals(OrderCommandType.RESET, ring.get(2).command);
        assertEquals(OrderCommandType.RESET, ring.get(3).command);
    }

    @Test
    void failedBatchDoesNotLeaveGapsOrPublishPartialCommands() {
        final var ring = RingBuffer.createSingleProducer(OrderCommand::new, 4);
        final var publisher = new DisruptorCommandPublisher(ring, true);
        final var failure = new IllegalArgumentException("invalid batch");
        assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> publisher.publishBatch(2, (cmd, seq, i) -> {
                    cmd.command = OrderCommandType.RESET;
                    if (i == 1) {
                        throw failure;
                    }
                }, null)));
        assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> publisher.publishBatch(2, (cmd, seq, i) -> cmd.command = OrderCommandType.RESET,
                        (low, high) -> { throw failure; })));
        assertEquals(3, ring.getCursor());
        for (int i = 0; i < 4; i++) {
            assertEquals(OrderCommandType.NOP, ring.get(i).command);
        }
    }

    @Test
    void shutdownRejectsBothSingleCommandOverloads() {
        for (boolean single : new boolean[]{false, true}) {
            final var publisher = new DisruptorCommandPublisher(RingBuffer.createMultiProducer(OrderCommand::new, 8), single);
            publisher.stopAdmissionAndPublishFinal((cmd, seq) -> cmd.command = OrderCommandType.SHUTDOWN_SIGNAL);
            assertThrows(IllegalStateException.class, () -> publisher.publish((cmd, seq) -> {}));
            assertThrows(IllegalStateException.class, () -> publisher.publish((cmd, type) -> cmd.command = type, OrderCommandType.NOP));
            assertThrows(IllegalStateException.class, () -> publisher.publishBatch(1, (cmd, seq, i) -> {}, null));
        }
    }


    @Test
    void explicitPersistIdAdvancesLocalFallbackSequence() {
        final class Publisher implements ICommandPublisher {
            final List<OrderCommand> published = new ArrayList<>();

            public int getBufferSize() {
                return 8;
            }

            public long publish(ObjLongConsumer<OrderCommand> translator) {
                throw new AssertionError();
            }

            public void publishBatch(int count, BatchTranslator translator, LongLongConsumer beforePublish) {
                final long low = published.size();
                for (int i = 0; i < count; i++) {
                    final OrderCommand command = new OrderCommand();
                    translator.translate(command, low + i, i);
                    published.add(command);
                }
                if (beforePublish != null) {
                    beforePublish.accept(low, low + count - 1);
                }
            }
        }
        final var publisher = new Publisher();
        final var api = new ExchangeApi(publisher, LZ4Factory.fastestJavaInstance().fastCompressor());
        api.submitCommandAsync(ApiPersistState.builder().dumpId(10).build());
        api.submitCommandAsync(ApiPersistState.builder().build());
        assertEquals(10, publisher.published.get(0).orderIdLo);
        assertEquals(10, publisher.published.get(1).orderIdLo);
        assertEquals(11, publisher.published.get(2).orderIdLo);
        assertEquals(11, publisher.published.get(3).orderIdLo);
    }

    @Test
    void nestedReplayBeforeTranslationDoesNotOverwriteTheOuterCommand() {
        final class Publisher implements ICommandPublisher {
            final OrderCommand outer = new OrderCommand();
            final OrderCommand inner = new OrderCommand();
            final ExchangeApi api = new ExchangeApi(this, LZ4Factory.fastestJavaInstance().fastCompressor());
            long next;

            public int getBufferSize() {
                return 2;
            }

            public long publish(ObjLongConsumer<OrderCommand> translator) {
                final long seq = next++;
                if (seq == 0) {
                    api.cancelOrder(11, 12, 13, 14, 15, 16, 17, 18);
                }
                translator.accept(seq == 0 ? outer : inner, seq);
                return seq;
            }

            public void publishBatch(int count, BatchTranslator translator, LongLongConsumer beforePublish) {
                throw new AssertionError();
            }
        }
        final var publisher = new Publisher();
        publisher.api.placeNewOrder(1, 2, 3, 4, 5, 6, 100, 110, 42, OrderAction.BID, OrderType.GTC, 7, 8, 9, 10, 5, 1000);
        final OrderCommand outer = publisher.outer;
        assertEquals(OrderCommandType.CANCEL_ORDER, publisher.inner.command);
        assertEquals(15, publisher.inner.orderIdLo);
        assertEquals(OrderCommandType.PLACE_ORDER, outer.command);
        assertEquals(CommandResultCode.NEW, outer.resultCode);
        assertEquals(1, outer.serviceFlags);
        assertEquals(2, outer.eventsGroup);
        assertEquals(3, outer.timestamp);
        assertEquals(4, outer.orderIdHi);
        assertEquals(5, outer.orderIdLo);
        assertEquals(6, outer.userCookie);
        assertEquals(7, outer.symbol);
        assertEquals(8, outer.uidHi);
        assertEquals(9, outer.uidLo);
        assertEquals(10, outer.orderTakerFee);
        assertEquals(5, outer.orderMakerFee);
        assertEquals(1000, outer.expireAt);
    }
}
