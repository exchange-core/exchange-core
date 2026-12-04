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

import exchange.core2.core.common.cmd.OrderCommand;

/**
 * Scratch command of one stage. Its thread writes it on every command, so there are 128 bytes between it and what the
 * heap has after it: other stages may read that on every command (see {@link LhsPad}).
 * <p>
 * There is no padding in front: it would have to be in a superclass of {@link OrderCommand} and double the size of
 * every slot of the Disruptor ring. What can be there and matters are mostly the columns and fences, which have their
 * own (the columns since revelator 0.6.1).
 */
final class StageCommand extends OrderCommand {
    long p17, p18, p19, p20, p21, p22, p23, p24, p25, p26, p27, p28, p29, p30, p31, p32;
}
