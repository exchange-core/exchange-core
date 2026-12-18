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
package exchange.core2.core.common.config;

import java.util.Locale;

/**
 * Which threads may submit commands through {@link exchange.core2.core.ExchangeApi}.
 */
public enum PublisherThreads {

    /**
     * Any threads, also at the same time (the default). {@link PipelineType#DISRUPTOR} has a multi-producer ring;
     * {@link PipelineType#DISRUPTOR_SINGLE} and {@link PipelineType#REVELATOR} take a lock for every publication.
     */
    MANY,

    /**
     * One thread at a time, without a lock: a single gateway thread or a feed such as an FPGA. The caller guarantees it.
     * <ul>
     *   <li>Another thread may take over only after a happens-before edge with the previous one (a thread start or join,
     *   a future, a volatile write and read).</li>
     *   <li>The exchange must be shut down after the last publication, the same way: the shutdown publishes the stop
     *   command itself.</li>
     *   <li>A publication from a callback of the same thread is allowed, as with {@link #MANY}.</li>
     * </ul>
     * A second thread that publishes while the first is inside a publication is detected only sometimes.
     * <p>
     * The lock cost the Revelator publisher about 27 ns per command on an EPYC 9R05 (AWS m8azn), a quarter of its time.
     * {@link PipelineType#DISRUPTOR} ignores this setting.
     */
    ONE;

    /**
     * System property that selects the default {@link PublisherThreads} when not explicitly configured.
     */
    public static final String SYSTEM_PROPERTY = "exchange.publisherThreads";

    /**
     * Resolves the default from the {@value #SYSTEM_PROPERTY} system property, falling back to {@link #MANY} when unset
     * or blank.
     *
     * @return resolved value
     */
    public static PublisherThreads defaultFromSystemProperty() {
        final String value = System.getProperty(SYSTEM_PROPERTY);
        if (value == null || value.isBlank()) {
            return MANY;
        }
        return PublisherThreads.valueOf(value.trim().toUpperCase(Locale.ROOT));
    }
}
