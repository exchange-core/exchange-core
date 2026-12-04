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

/**
 * First superclass of objects that one thread writes on every command: 128 bytes between their fields and whatever the
 * heap has in front of them (the adjacent-line prefetcher pulls cache lines in pairs). Without it the fields share a
 * line with small objects other stages read on every command, and which ones depends on the last GC.
 */
abstract class LhsPad {
    // fills the gap after the object header, so no field of a subclass gets there
    int p00;
    long p01, p02, p03, p04, p05, p06, p07, p08, p09, p10, p11, p12, p13, p14, p15, p16;
}
