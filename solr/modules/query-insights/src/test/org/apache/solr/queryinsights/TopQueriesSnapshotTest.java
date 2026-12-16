/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package org.apache.solr.queryinsights;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.FileSystems;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.LongSupplier;
import java.util.stream.Stream;
import org.apache.logging.log4j.core.LogEvent;
import org.apache.lucene.tests.util.LuceneTestCase;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.util.SuppressForbidden;
import org.apache.solr.util.LogListener;
import org.junit.Test;

@LuceneTestCase.SuppressFileSystems("ExtrasFS")
public class TopQueriesSnapshotTest extends SolrTestCase {
  private static final long MINUTE = TimeUnit.MINUTES.toMillis(1);
  private static final long WINDOW = 5 * MINUTE;
  private static final long T0 = 1000 * TimeUnit.DAYS.toMillis(1);

  private static final QueryInsightsSettings SETTINGS = QueryInsightsSettings.resolve(Map.of());

  private final AtomicLong clock = new AtomicLong(T0);

  private TopQueriesRecorder recorderWith(long now, long... values) {
    TopQueriesRecorder recorder = new TopQueriesRecorder(3, WINDOW, clock::get);
    clock.set(now);
    for (long value : values) {
      TopQueryRecord record = new TopQueryRecord();
      record.latencyMs = value;
      record.params = "q" + value;
      record.collection = "c";
      record.features = List.of("facet");
      record.partialResults = true;
      record.hits = value;
      record.timestamp = now;
      recorder.record(value, TopQueriesRecorder.windowStart(now, WINDOW), record);
    }
    return recorder;
  }

  private Path writeSnapshot() {
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    TopQueriesRecorder old = recorderWith(T0, 5, 9);
    clock.set(T0 + WINDOW);
    TopQueryRecord record = new TopQueryRecord();
    record.latencyMs = 7;
    record.params = "q7";
    old.record(7, TopQueriesRecorder.windowStart(T0 + WINDOW, WINDOW), record);
    write(file, Map.of(QueryInsightsSettings.LATENCY, old));
    return file;
  }

  private static void write(Path file, Map<String, TopQueriesRecorder> recorders) {
    TopQueriesSnapshot.write(file, recorders, SETTINGS);
  }

  private static void restore(
      Path file, Map<String, TopQueriesRecorder> recorders, LongSupplier now) {
    TopQueriesSnapshot.restore(file, recorders, SETTINGS, now);
  }

  private List<String> restoreAt(Path file, long now) {
    TopQueriesRecorder fresh = new TopQueriesRecorder(3, WINDOW, clock::get);
    restore(file, Map.of(QueryInsightsSettings.LATENCY, fresh), () -> now);
    clock.set(now);
    return fresh.topQueries(now).stream().map(r -> r.params).toList();
  }

  private TopQueriesRecorder exportingRecorder(List<TopQueriesRecorder.Window> exported) {
    return new TopQueriesRecorder(3, WINDOW, clock::get, exported::add, new LongAdder());
  }

  private static void record(TopQueriesRecorder recorder, long value, long now) {
    TopQueryRecord record = new TopQueryRecord();
    record.latencyMs = value;
    record.params = "q" + value;
    recorder.record(value, TopQueriesRecorder.windowStart(now, WINDOW), record);
  }

  @Test
  public void testExportedWindowIsNotExportedAgainAfterRestore() {
    List<TopQueriesRecorder.Window> exported = new ArrayList<>();
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    TopQueriesRecorder old = exportingRecorder(exported);
    clock.set(T0);
    record(old, 5, T0);
    record(old, 9, T0);
    old.exportCurrent();
    assertEquals(1, exported.size());
    write(file, Map.of(QueryInsightsSettings.LATENCY, old));

    exported.clear();
    TopQueriesRecorder fresh = exportingRecorder(exported);
    restore(file, Map.of(QueryInsightsSettings.LATENCY, fresh), () -> T0);
    assertEquals(List.of("q9", "q5"), fresh.topQueries(T0).stream().map(r -> r.params).toList());
    fresh.topQueries(T0 + WINDOW);
    assertTrue(exported.isEmpty());
  }

  @Test
  public void testEntriesRecordedAfterRestoreAreStillExported() {
    List<TopQueriesRecorder.Window> exported = new ArrayList<>();
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    TopQueriesRecorder old = exportingRecorder(exported);
    clock.set(T0);
    record(old, 5, T0);
    old.exportCurrent();
    write(file, Map.of(QueryInsightsSettings.LATENCY, old));

    exported.clear();
    TopQueriesRecorder fresh = exportingRecorder(exported);
    restore(file, Map.of(QueryInsightsSettings.LATENCY, fresh), () -> T0);
    record(fresh, 7, T0);
    fresh.topQueries(T0 + WINDOW);
    assertEquals(1, exported.size());
    assertEquals(List.of("q7"), exported.get(0).records().stream().map(r -> r.params).toList());
  }

  @Test
  public void testUnexportedWindowIsExportedAfterRestore() {
    List<TopQueriesRecorder.Window> exported = new ArrayList<>();
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    write(file, Map.of(QueryInsightsSettings.LATENCY, recorderWith(T0, 5)));

    TopQueriesRecorder fresh = exportingRecorder(exported);
    restore(file, Map.of(QueryInsightsSettings.LATENCY, fresh), () -> T0);
    fresh.topQueries(T0 + WINDOW);
    assertEquals(1, exported.size());
  }

  @Test
  public void testRoundTripKeepsBothWindows() {
    Path file = writeSnapshot();
    assertEquals(List.of("q9", "q7", "q5"), restoreAt(file, T0 + WINDOW + 1));
    assertTrue(Files.exists(file));
  }

  @Test
  public void testRoundTripKeepsAllFields() {
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    write(file, Map.of(QueryInsightsSettings.LATENCY, recorderWith(T0, 5)));
    TopQueriesRecorder fresh = new TopQueriesRecorder(3, WINDOW, clock::get);
    restore(file, Map.of(QueryInsightsSettings.LATENCY, fresh), () -> T0);
    TopQueryRecord record = fresh.topQueries(T0).get(0);
    assertEquals("q5", record.params);
    assertEquals("c", record.collection);
    assertEquals(List.of("facet"), record.features);
    assertEquals(Boolean.TRUE, record.partialResults);
    assertEquals(Long.valueOf(5), record.hits);
    assertEquals(T0, record.timestamp);
    assertNull(record.cpuTimeMs);
  }

  @Test
  public void testRestoreRecomputesThreshold() {
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    write(file, Map.of(QueryInsightsSettings.LATENCY, recorderWith(T0, 5, 9, 7)));
    TopQueriesRecorder fresh = new TopQueriesRecorder(3, WINDOW, clock::get);
    restore(file, Map.of(QueryInsightsSettings.LATENCY, fresh), () -> T0);
    assertFalse(fresh.wouldQualify(5, T0));
    assertTrue(fresh.wouldQualify(6, T0));
  }

  @Test
  public void testSameWindowRestoresBoth() {
    Path file = writeSnapshot();
    assertEquals(List.of("q9", "q7", "q5"), restoreAt(file, T0 + WINDOW + 2 * MINUTE));
  }

  @Test
  public void testOneWindowLaterCurrentBecomesPrevious() {
    Path file = writeSnapshot();
    assertEquals(List.of("q7"), restoreAt(file, T0 + 2 * WINDOW));
    assertTrue(Files.exists(file));
  }

  @Test
  public void testTwoWindowsLaterDeletesFileWithOneInfo() {
    Path file = writeSnapshot();
    try (LogListener listener = LogListener.info(TopQueriesSnapshot.class)) {
      assertEquals(List.of(), restoreAt(file, T0 + 3 * WINDOW));
      assertNotNull(listener.pollMessage());
      assertNull(listener.pollMessage());
    }
    assertFalse(Files.exists(file));
  }

  @Test
  public void testDifferentWindowSizeDeletesFile() {
    Path file = writeSnapshot();
    TopQueriesRecorder other = new TopQueriesRecorder(3, MINUTE, clock::get);
    restore(file, Map.of(QueryInsightsSettings.LATENCY, other), () -> T0 + WINDOW + 1);
    assertEquals(List.of(), other.topQueries(T0 + WINDOW + 1));
    assertFalse(Files.exists(file));
  }

  @Test
  public void testChangedRedactionSettingsDeleteFile() {
    for (Map<String, String> changed :
        List.of(
            Map.of("params.hidden", "q"),
            Map.of("params.max.length", "100"),
            Map.of("collections.excluded", "c1"))) {
      Path file = writeSnapshot();
      TopQueriesRecorder fresh = new TopQueriesRecorder(3, WINDOW, clock::get);
      try (LogListener listener = LogListener.info(TopQueriesSnapshot.class)) {
        TopQueriesSnapshot.restore(
            file,
            Map.of(QueryInsightsSettings.LATENCY, fresh),
            QueryInsightsSettings.resolve(changed),
            () -> T0 + WINDOW + 1);
        assertNotNull(changed.toString(), listener.pollMessage());
        assertNull(listener.pollMessage());
      }
      assertEquals(changed.toString(), List.of(), fresh.topQueries(T0 + WINDOW + 1));
      assertFalse(changed.toString(), Files.exists(file));
    }
  }

  @Test
  public void testSnapshotWithoutRedactionSettingsIsDiscarded() throws IOException {
    Path file = writeSnapshot();
    String json = Files.readString(file);
    Files.writeString(file, json.replaceFirst("\"redaction\":\\{[^}]*\\},?", ""));
    assertFalse(Files.readString(file).contains("redaction"));
    assertEquals(List.of(), restoreAt(file, T0 + WINDOW + 1));
    assertFalse(Files.exists(file));
  }

  @Test
  public void testCorruptFileDeletedWithOneWarn() throws IOException {
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    Files.writeString(file, "{\"types\": {\"latency\": ", StandardCharsets.UTF_8);
    try (LogListener listener = LogListener.warn(TopQueriesSnapshot.class)) {
      assertEquals(List.of(), restoreAt(file, T0));
      assertNotNull(listener.pollMessage());
      assertNull(listener.pollMessage());
    }
    assertFalse(Files.exists(file));
  }

  @Test
  @SuppressForbidden(reason = "inspects the log4j event for a logged throwable")
  public void testCorruptFileWarnDoesNotLogFileContent() throws IOException {
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    Files.writeString(
        file,
        "{\"types\":{\"latency\":{\"current\":[{\"params\":\"q=secret\" \"x\":1}]}}}",
        StandardCharsets.UTF_8);
    try (LogListener listener = LogListener.warn(TopQueriesSnapshot.class)) {
      assertEquals(List.of(), restoreAt(file, T0));
      LogEvent event = listener.getQueue().poll();
      assertNotNull(event);
      assertFalse(event.getMessage().getFormattedMessage().contains("secret"));
      assertNull(event.getThrown());
    }
    assertFalse(Files.exists(file));
  }

  @Test
  public void testRestoreDeletesLeftoverTempFiles() throws IOException {
    Path dir = createTempDir();
    Path leftover = Files.createTempFile(dir, "query-insights-snapshot", ".tmp");
    Path unrelated = Files.createFile(dir.resolve("other.tmp"));
    assertEquals(List.of(), restoreAt(dir.resolve(TopQueriesSnapshot.FILE_NAME), T0));
    assertFalse(Files.exists(leftover));
    assertTrue(Files.exists(unrelated));
  }

  @Test
  public void testWrittenFileIsOwnerOnlyAndReplacesPreviousOne() throws IOException {
    assumeTrue(
        "needs POSIX permissions",
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    write(file, Map.of(QueryInsightsSettings.LATENCY, recorderWith(T0, 5)));
    write(file, Map.of(QueryInsightsSettings.LATENCY, recorderWith(T0, 9)));
    assertEquals(
        Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE),
        Files.getPosixFilePermissions(file));
    assertEquals(List.of("q9"), restoreAt(file, T0));
    try (Stream<Path> files = Files.list(file.getParent())) {
      assertEquals(List.of(file), files.toList());
    }
  }

  @Test
  @SuppressForbidden(reason = "inspects the log4j event for a logged throwable")
  public void testFailedWriteWarnsAndLeavesNothingBehind() throws IOException {
    assumeTrue(
        "needs POSIX permissions",
        FileSystems.getDefault().supportedFileAttributeViews().contains("posix"));
    Path dir = createTempDir();
    Files.setPosixFilePermissions(
        dir, Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_EXECUTE));
    try {
      assumeFalse("directory is writable despite permissions", Files.isWritable(dir));
      try (LogListener listener = LogListener.warn(TopQueriesSnapshot.class)) {
        write(
            dir.resolve(TopQueriesSnapshot.FILE_NAME),
            Map.of(QueryInsightsSettings.LATENCY, recorderWith(T0, 5)));
        LogEvent warn = listener.getQueue().poll();
        assertNotNull(warn);
        assertNull(warn.getThrown());
      }
    } finally {
      Files.setPosixFilePermissions(dir, PosixFilePermissions.fromString("rwx------"));
    }
    try (Stream<Path> files = Files.list(dir)) {
      assertEquals(List.of(), files.toList());
    }
  }

  @Test
  public void testMissingFileIsIgnored() {
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    assertEquals(List.of(), restoreAt(file, T0));
  }

  @Test
  public void testNothingRecordedWritesNoTypes() {
    Path file = createTempDir().resolve(TopQueriesSnapshot.FILE_NAME);
    write(
        file, Map.of(QueryInsightsSettings.LATENCY, new TopQueriesRecorder(3, WINDOW, clock::get)));
    assertEquals(List.of(), restoreAt(file, T0));
    assertTrue(Files.exists(file));
  }
}
