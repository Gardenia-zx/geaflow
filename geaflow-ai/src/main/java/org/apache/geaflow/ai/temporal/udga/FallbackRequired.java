/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

package org.apache.geaflow.ai.temporal.udga;

import com.google.gson.JsonObject;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;

/** A classified request to discard uncommitted local work and replay outside the UDGA. */
public final class FallbackRequired extends Exception {

    private static final long serialVersionUID = 1L;
    private final String report;
    private final transient List<NormalizedMemoryEvent> timeline;
    private final transient TemporalPropagation propagation;

    FallbackRequired(JsonObject report) {
        this(report.toString(), Collections.emptyList(), null);
    }

    private FallbackRequired(String report, List<NormalizedMemoryEvent> timeline,
                             TemporalPropagation propagation) {
        super("Local execution requires external full replay");
        this.report = report;
        this.timeline = Collections.unmodifiableList(new ArrayList<>(timeline));
        this.propagation = propagation;
    }

    FallbackRequired withContext(List<NormalizedMemoryEvent> events, TemporalPropagation options) {
        return new FallbackRequired(report, events, options);
    }

    List<NormalizedMemoryEvent> getTimeline() {
        return timeline;
    }

    TemporalPropagation getPropagation() {
        return propagation;
    }

    public JsonObject toJson() {
        return new TemporalJsonCodec().parseObject(report);
    }
}
