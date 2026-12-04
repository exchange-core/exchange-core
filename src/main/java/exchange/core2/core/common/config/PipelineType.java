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
package exchange.core2.core.common.config;

import java.util.Locale;

/**
 * Selectable messaging pipeline backend for {@link exchange.core2.core.ExchangeCore}.
 */
public enum PipelineType {

    /**
     * Legacy LMAX Disruptor pipeline with {@code ProducerType.MULTI}.
     */
    DISRUPTOR,

    /**
     * LMAX Disruptor pipeline with {@code ProducerType.SINGLE} guarded by a single-producer admission lock.
     */
    DISRUPTOR_SINGLE,

    /**
     * Revelator pipeline using fixed-size command frames, inline command grouping, and dense stage columns.
     */
    REVELATOR;

    /**
     * System property that selects the default {@link PipelineType} when not explicitly configured.
     */
    public static final String SYSTEM_PROPERTY = "exchange.pipeline";

    /**
     * Resolves the default pipeline type from the {@value #SYSTEM_PROPERTY} system property,
     * falling back to {@link #DISRUPTOR} when unset or blank.
     *
     * @return resolved pipeline type
     */
    public static PipelineType defaultFromSystemProperty() {
        final String value = System.getProperty(SYSTEM_PROPERTY);
        if (value == null || value.isBlank()) {
            return DISRUPTOR;
        }
        return PipelineType.valueOf(value.trim().toUpperCase(Locale.ROOT));
    }
}
