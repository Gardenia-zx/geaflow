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

package org.apache.geaflow.ai.temporal.benchmark;

import com.google.gson.JsonObject;
import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import org.apache.geaflow.ai.temporal.api.QueryMode;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Method;
import org.apache.geaflow.ai.temporal.benchmark.TemporalBenchmarkMethods.Session;
import org.apache.geaflow.ai.temporal.codec.TemporalJsonCodec;
import org.apache.geaflow.ai.temporal.semantics.NormalizedMemoryEvent;
import org.apache.geaflow.ai.temporal.udga.BatchCoordinator;
import org.apache.geaflow.cluster.rpc.RpcEndpointRefFactory;
import org.apache.hadoop.fs.FileSystem;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.condition.DisabledOnOs;
import org.junit.jupiter.api.condition.OS;
import org.junit.jupiter.api.io.CleanupMode;
import org.junit.jupiter.api.io.TempDir;

/** Self-contained submission test: no helpers from unsubmitted unit-test sources. */
public class TemporalWeek13BenchmarkIntegrationTest {

    @TempDir(cleanup = CleanupMode.ON_SUCCESS)
    Path directory;

    @Test
    public void lossyMethodsPreserveLedgerAndDeclareUnsupportedQueries() throws Exception {
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents();
        List<NormalizedMemoryEvent> block = new ArrayList<>();
        events.stream().filter(event -> event.getFactKey().equals(events.get(0).getFactKey())).forEach(block::add);
        for (Method method : Arrays.asList(Method.LWW, Method.SINGLE_TIMESTAMP)) {
            for (int round = 0; round < 2; round++) {
                try (Session session = TemporalBenchmarkMethods.open(method, directory)) {
                    int accepted = 0;
                    int duplicates = 0;
                    int lossy = 0;
                    for (NormalizedMemoryEvent event : block) {
                        TemporalBenchmarkMethods.Update update = session.apply(Collections.singletonList(event));
                        accepted += update.accepted;
                        duplicates += update.duplicates;
                        lossy += update.lossyNoops;
                    }
                    Assertions.assertEquals(20, accepted);
                    Assertions.assertEquals(block.size() - 20, duplicates);
                    Assertions.assertEquals(2, lossy);
                    Assertions.assertTrue(session.snapshot().getState().getVersions().isEmpty());
                    JsonObject late = new TemporalJsonCodec().eventToJson(block.get(0));
                    late.addProperty("id", "late-arrival");
                    session.apply(Collections.singletonList(new TemporalJsonCodec().decodeEvent(late)));
                    Assertions.assertTrue(session.snapshot().getState().getVersions().isEmpty());
                    Assertions.assertNull(session.query(new TemporalBenchmarkQueries.Query(0, QueryMode.HISTORICAL,
                        block.get(0).getFactKey(), block.get(0).getValidTime().getStart(), null, 1)));
                    String before = TemporalBenchmarkMetrics.digest(session.snapshot());
                    JsonObject reused = new TemporalJsonCodec().eventToJson(block.get(0));
                    reused.addProperty("scope", "reused-id");
                    reused.remove("payloadHash");
                    Assertions.assertThrows(IllegalArgumentException.class,
                        () -> session.apply(Arrays.asList(events.get(events.size() - 1),
                            new TemporalJsonCodec().decodeEvent(reused))));
                    Assertions.assertEquals(before, TemporalBenchmarkMetrics.digest(session.snapshot()));
                }
            }
        }
    }

    @Test
    public void runnerSeparatesWarmupResetsStateAndRecomputesFromRawCsv() throws Exception {
        TemporalBenchmarkConfig config = new TemporalBenchmarkConfig(false, 1, 2, 72, 24, 120, 900);
        Path verify = directory.resolve("verify");
        Path measured = directory.resolve("measure");
        TemporalBenchmarkRunner.verify(config, Method.SINGLE_TIMESTAMP, 1000, 1, verify);
        TemporalBenchmarkRunner.measure(config, Method.SINGLE_TIMESTAMP, 1000, 1,
            verify.resolve("reference.json"), measured);
        JsonObject summary = TemporalBenchmarkRunner.summarize(measured);
        Assertions.assertTrue(TemporalBenchmarkRunner.read(measured.resolve("preparation.json"))
            .get("inputAndReferencePreparationWallNanos").getAsLong() > 0);
        Assertions.assertEquals("COMPLETED", summary.get("status").getAsString());
        Assertions.assertFalse(summary.get("formalComparable").getAsBoolean());
        Assertions.assertEquals(1, summary.get("warmupTrials").getAsInt());
        Assertions.assertEquals(2, summary.get("measuredTrials").getAsInt());
        Assertions.assertEquals(48, summary.get("submittedAttempts").getAsInt());
        Assertions.assertEquals(144, summary.get("queryRequests").getAsInt());
        Assertions.assertEquals(48, summary.get("supportedQueries").getAsInt());
        Assertions.assertTrue(summary.getAsJsonObject("queryE2eWallNanos")
            .getAsJsonObject("HISTORICAL").get("p50").isJsonNull());
        Assertions.assertTrue(summary.get("fullTaskAccuracy").getAsDouble() < 1);
        Assertions.assertEquals(summary, TemporalBenchmarkRunner.read(measured.resolve("summary.json")));
        JsonObject reference = TemporalBenchmarkRunner.read(measured.resolve("reference.json"));
        JsonObject corrupted = new TemporalJsonCodec().parseObject(reference.toString());
        corrupted.addProperty("configSha256", "wrong");
        TemporalBenchmarkRunner.write(measured.resolve("reference.json"), corrupted);
        Assertions.assertThrows(IOException.class, () -> TemporalBenchmarkRunner.summarize(measured));
        TemporalBenchmarkRunner.write(measured.resolve("reference.json"), reference);
        List<String> trials = Files.readAllLines(measured.resolve("trials.csv"), StandardCharsets.UTF_8);
        Assertions.assertEquals(4, trials.size());
        Assertions.assertEquals(trials.get(1).split(",")[3], trials.get(2).split(",")[3]);
        Files.delete(measured.resolve("result.json"));
        JsonObject partial = TemporalBenchmarkRunner.summarize(measured);
        Assertions.assertEquals("INSUFFICIENT_REPETITIONS", partial.get("status").getAsString());
        Assertions.assertTrue(partial.getAsJsonObject("batchE2eWallNanos").get("p95").isJsonNull());
        List<String> queries = Files.readAllLines(measured.resolve("queries.csv"), StandardCharsets.UTF_8);
        List<String> duplicate = new ArrayList<>(queries);
        duplicate.set(duplicate.size() - 1, duplicate.get(duplicate.size() - 2));
        Files.write(measured.resolve("queries.csv"), duplicate, StandardCharsets.UTF_8);
        Assertions.assertThrows(IOException.class, () -> TemporalBenchmarkRunner.summarize(measured));
        Files.write(measured.resolve("queries.csv"), queries.subList(0, queries.size() - 1), StandardCharsets.UTF_8);
        Assertions.assertThrows(IOException.class, () -> TemporalBenchmarkRunner.summarize(measured));
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> TemporalBenchmarkRunner.verify(config, Method.LWW, 1000, 1, verify));
    }

    @Test
    public void queryPlanAndMetricsPreserveBoundariesAndMissingValues() {
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents();
        List<TemporalBenchmarkQueries.Query> first = TemporalBenchmarkQueries.generate(events, 900, 261450009L);
        List<TemporalBenchmarkQueries.Query> second = TemporalBenchmarkQueries.generate(events, 900, 261450009L);
        Assertions.assertEquals(900, first.size());
        for (int index = 0; index < first.size(); index++) {
            Assertions.assertEquals(first.get(index).toJson(), second.get(index).toJson());
        }
        for (QueryMode mode : QueryMode.values()) {
            Assertions.assertEquals(300, first.stream().filter(query -> query.mode == mode).count());
        }
        Assertions.assertEquals(10L, TemporalBenchmarkMetrics.quantile(Arrays.asList(20L, 0L, 10L), 0.5));
        Assertions.assertEquals(20L, TemporalBenchmarkMetrics.quantile(Arrays.asList(20L, 0L, 10L), 0.95));
        Assertions.assertNull(TemporalBenchmarkMetrics.quantile(Collections.emptyList(), 0.95));
        Assertions.assertTrue(TemporalBenchmarkMetrics.conflictScore(0, 0, 0).get("f1").isJsonNull());
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> new TemporalBenchmarkConfig(true, 0, 1, 900, 0, 120, 900));
        JsonObject modified = TemporalBenchmarkConfig.smoke().toJson();
        modified.addProperty("workers", 1);
        Assertions.assertThrows(IllegalArgumentException.class, () -> TemporalBenchmarkConfig.fromJson(modified));
    }

    @Test
    public void equalLogicalValuesAreCorrectDespiteDifferentVersionIds() throws Exception {
        NormalizedMemoryEvent event = SyntheticEventGenerator.generate(261450009L, 1000).getEvents().get(0);
        TemporalBenchmarkQueries.Query query = new TemporalBenchmarkQueries.Query(0, QueryMode.CURRENT,
            event.getFactKey(), event.getValidTime().getStart(), null, 1);
        try (Session lww = TemporalBenchmarkMethods.open(Method.LWW, directory);
             Session oracle = TemporalBenchmarkMethods.open(Method.FULL_REPLAY_ORACLE, directory)) {
            lww.apply(Collections.singletonList(event));
            oracle.apply(Collections.singletonList(event));
            Assertions.assertNotEquals(lww.snapshot().getState().getVersions().get(0).getId(),
                oracle.snapshot().getState().getVersions().get(0).getId());
            Assertions.assertEquals(TemporalBenchmarkMetrics.answer(oracle.snapshot(), query, oracle.query(query)),
                TemporalBenchmarkMetrics.answer(lww.snapshot(), query, lww.query(query)));
        }
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    public void repeatedLocalJobsReleaseOnlyTheirOwnResources() throws Exception {
        FileSystem unrelated = FileSystem.newInstance(URI.create("file:///"),
            new org.apache.hadoop.conf.Configuration());
        Thread unrelatedHook = new Thread(() -> { }, "week13-unrelated-hook");
        Runtime.getRuntime().addShutdownHook(unrelatedHook);
        try {
            Map<Object, Object> files = uniqueFileSystems();
            Map<Thread, Thread> hooks = localJobHooks();
            Map<Object, Object> refs = rpcRefs();
            Map<String, NormalizedMemoryEvent> unique = new LinkedHashMap<>();
            for (NormalizedMemoryEvent event : SyntheticEventGenerator.generate(261450009L, 1000).getEvents()) {
                unique.putIfAbsent(event.getEventId(), event);
                if (unique.size() == 3) {
                    break;
                }
            }
            try (Session session = TemporalBenchmarkMethods.open(Method.UDGA, directory.resolve("resources"));
                 Session oracle = TemporalBenchmarkMethods.open(Method.FULL_REPLAY_ORACLE, directory)) {
                for (NormalizedMemoryEvent event : unique.values()) {
                    session.apply(Collections.singletonList(event));
                    oracle.apply(Collections.singletonList(event));
                    Assertions.assertEquals(oracle.snapshot(), session.snapshot());
                    Assertions.assertEquals(files, uniqueFileSystems(), "Completed jobs retain unique Hadoop instances");
                    Assertions.assertEquals(hooks, localJobHooks(), "Completed jobs retain shutdown hooks");
                    Assertions.assertEquals(refs, rpcRefs(), "Completed jobs retain RPC clients");
                    Assertions.assertTrue(allHooks().containsKey(unrelatedHook));
                    Assertions.assertTrue(uniqueFileSystems().containsValue(unrelated));
                }
            }
        } finally {
            Runtime.getRuntime().removeShutdownHook(unrelatedHook);
            unrelated.close();
        }
    }

    private static Object field(Object owner, Class<?> type, String name) throws Exception {
        Field field = type.getDeclaredField(name);
        field.setAccessible(true);
        return field.get(owner);
    }

    private static Map<Object, Object> uniqueFileSystems() throws Exception {
        Object cache = field(null, FileSystem.class, "CACHE");
        Map<Object, Object> result = new HashMap<>();
        synchronized (cache) {
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) field(cache, cache.getClass(), "map")).entrySet()) {
                if (((Number) field(entry.getKey(), entry.getKey().getClass(), "unique")).longValue() != 0) {
                    result.put(entry.getKey(), entry.getValue());
                }
            }
        }
        return result;
    }

    private static Map<Thread, Thread> allHooks() throws Exception {
        Class<?> type = Class.forName("java.lang.ApplicationShutdownHooks");
        synchronized (type) {
            return new IdentityHashMap<>((Map<Thread, Thread>) field(null, type, "hooks"));
        }
    }

    private static Map<Thread, Thread> localJobHooks() throws Exception {
        Map<Thread, Thread> result = new IdentityHashMap<>();
        for (Thread hook : allHooks().keySet()) {
            Object target = field(hook, Thread.class, "target");
            if (target != null && (target.getClass().getName().equals("com.baidu.brpc.server.CommunicationServer$1")
                || target.getClass().getName().startsWith("org.apache.geaflow.cluster.common.AbstractComponent$$Lambda"))) {
                result.put(hook, hook);
            }
        }
        return result;
    }

    private static Map<Object, Object> rpcRefs() throws Exception {
        Object factory = RpcEndpointRefFactory.getInstance();
        return factory == null ? Collections.emptyMap()
            : new HashMap<>((Map<?, ?>) field(factory, factory.getClass(), "endpointRefMap"));
    }

    @Test
    @DisabledOnOs(OS.WINDOWS)
    public void profilingDoesNotChangeTruthOrBusinessCounters() throws Exception {
        List<NormalizedMemoryEvent> events = SyntheticEventGenerator.generate(261450009L, 1000).getEvents().subList(0, 1);
        String previous = System.getProperty("temporal.benchmark.profile");
        try {
            System.clearProperty("temporal.benchmark.profile");
            BatchCoordinator plain = new BatchCoordinator(directory.resolve("plain"));
            plain.applyBatch(events);
            Assertions.assertEquals(new JsonObject(), plain.getLastProfile());
            System.setProperty("temporal.benchmark.profile", "true");
            BatchCoordinator observed = new BatchCoordinator(directory.resolve("observed"));
            observed.applyBatch(events);
            Assertions.assertEquals(plain.getSnapshot(), observed.getSnapshot());
            Assertions.assertEquals(plain.getCommittedExecution(), observed.getCommittedExecution());
            JsonObject worker = observed.getLastProfile().getAsJsonObject("session");
            Assertions.assertTrue(worker.get("workerProcessCalls").getAsLong() > 0);
            Assertions.assertEquals(worker.get("workerProcessCalls"), worker.get("workerCpuSupportedCalls"));
            Assertions.assertTrue(worker.get("workerProcessCpuNanos").getAsLong() >= 0);
            observed.applyBatch(events);
            JsonObject duplicate = observed.getLastProfile().getAsJsonObject("session");
            Assertions.assertEquals(0, duplicate.get("workerProcessCalls").getAsInt());
            Assertions.assertEquals(0, duplicate.get("workerProcessCpuNanos").getAsLong());
            Assertions.assertEquals(plain.getSnapshot(), observed.getSnapshot());
        } finally {
            if (previous == null) {
                System.clearProperty("temporal.benchmark.profile");
            } else {
                System.setProperty("temporal.benchmark.profile", previous);
            }
        }
    }

    @Test
    @Tag("udga-packaged")
    @DisabledOnOs(OS.WINDOWS)
    public void deliveredJarRunsAllFourMethodsInIsolatedJvms() throws Exception {
        Path jar = Paths.get(System.getProperty("temporal.udga.jar"));
        Assertions.assertTrue(Files.isRegularFile(jar));
        Path output = directory.resolve("packaged-smoke");
        Path log = directory.resolve("packaged-smoke.log");
        Process child = new ProcessBuilder(Paths.get(System.getProperty("java.home"), "bin", "java").toString(),
            "-Xms2g", "-Xmx2g", "-XX:+UseG1GC", "-Duser.timezone=UTC", "-cp", jar.toAbsolutePath().toString(),
            TemporalBenchmarkCli.class.getName(), "smoke", output.toString())
            .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        try {
            Assertions.assertTrue(child.waitFor(5, TimeUnit.MINUTES), "Packaged smoke timed out: " + log);
            Assertions.assertEquals(0, child.exitValue(), "See " + log);
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                child.waitFor();
            }
        }
        Assertions.assertEquals(4, TemporalBenchmarkRunner.read(output.resolve("result.json"))
            .get("completedCells").getAsInt());
        for (Method method : Method.values()) {
            String measuredLog = new String(Files.readAllBytes(output.resolve(method.name()
                + "-1000-1000/measure.log")), StandardCharsets.UTF_8);
            Assertions.assertFalse(measuredLog.contains(" INFO ") || measuredLog.contains(" DEBUG "),
                "Benchmark child did not apply WARN to its active logging backend");
            Path cell = output.resolve(method.name() + "-1000-1000/measure");
            JsonObject summary = TemporalBenchmarkRunner.summarize(cell);
            Assertions.assertEquals("COMPLETED", summary.get("status").getAsString());
            Assertions.assertEquals(2, summary.get("measuredTrials").getAsInt());
            Assertions.assertFalse(summary.get("formalComparable").getAsBoolean());
            if (method == Method.UDGA || method == Method.FULL_REPLAY_ORACLE) {
                Assertions.assertEquals(1.0, summary.get("fullTaskAccuracy").getAsDouble());
            }
        }
    }

    @Test
    @Tag("udga-packaged")
    @DisabledOnOs(OS.WINDOWS)
    public void exhaustedBudgetKeepsEveryCellAndCannotPublishSuccess() throws Exception {
        Path output = directory.resolve("budget");
        Assertions.assertFalse(TemporalBenchmarkCli.matrix(
            new TemporalBenchmarkConfig(false, 1, 2, 72, 24, 120, 1), output));
        JsonObject result = TemporalBenchmarkRunner.read(output.resolve("result.json"));
        Assertions.assertEquals("INCOMPLETE", result.get("status").getAsString());
        Assertions.assertTrue(result.get("completedCells").getAsInt() < 4);
        List<String> matrix = Files.readAllLines(output.resolve("matrix.csv"), StandardCharsets.UTF_8);
        Assertions.assertEquals(5, matrix.size());
        Assertions.assertTrue(matrix.stream().anyMatch(line -> line.contains("NOT_RUN_BUDGET")));
        Assertions.assertFalse(matrix.stream().anyMatch(line -> line.contains("VERIFYING") || line.contains("MEASURING")));
        String original = new String(Files.readAllBytes(output.resolve("result.json")), StandardCharsets.UTF_8);
        Assertions.assertThrows(IllegalArgumentException.class,
            () -> TemporalBenchmarkCli.matrix(TemporalBenchmarkConfig.smoke(), output));
        Assertions.assertEquals(original, new String(Files.readAllBytes(output.resolve("result.json")), StandardCharsets.UTF_8));
    }
}
