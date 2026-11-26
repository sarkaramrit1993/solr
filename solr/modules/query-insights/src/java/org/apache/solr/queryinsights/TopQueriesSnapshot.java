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
import java.lang.invoke.MethodHandles;
import java.nio.file.DirectoryStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileAttribute;
import java.nio.file.attribute.PosixFilePermission;
import java.nio.file.attribute.PosixFilePermissions;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.function.LongSupplier;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.util.Utils;
import org.apache.solr.core.CoreContainer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the recorders to one file in the Solr home when the node shuts down and loads them again
 * at start, so a restart does not empty the ranking. A crash writes nothing.
 */
final class TopQueriesSnapshot {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  static final String FILE_NAME = "query-insights-snapshot.json";

  private static final String TEMP_PREFIX = "query-insights-snapshot";

  private TopQueriesSnapshot() {}

  static Path path(CoreContainer cc) {
    Path path = cc.getSolrHome().resolve(FILE_NAME);
    cc.assertPathAllowed(path);
    return path;
  }

  static void write(
      Path target, Map<String, TopQueriesRecorder> recorders, QueryInsightsSettings settings) {
    Map<String, Object> types = new LinkedHashMap<>();
    recorders.forEach(
        (type, recorder) -> {
          TopQueriesRecorder.Snapshot snapshot = recorder.snapshot();
          if (snapshot != null) {
            types.put(type, toMap(snapshot));
          }
        });
    Path temp = null;
    try {
      temp = Files.createTempFile(target.getParent(), TEMP_PREFIX, ".tmp", ownerOnly(target));
      Files.write(temp, Utils.toJSON(Map.of("redaction", redaction(settings), "types", types)));
      Files.move(temp, target, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
    } catch (IOException | RuntimeException e) {
      log.warn("Query Insights could not write its restart snapshot: {}", e.getClass().getName());
      if (temp != null) {
        delete(temp);
      }
    }
  }

  private static FileAttribute<?>[] ownerOnly(Path target) {
    if (!target.getFileSystem().supportedFileAttributeViews().contains("posix")) {
      return new FileAttribute<?>[0];
    }
    return new FileAttribute<?>[] {
      PosixFilePermissions.asFileAttribute(
          Set.of(PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE))
    };
  }

  static void restore(
      Path path,
      Map<String, TopQueriesRecorder> recorders,
      QueryInsightsSettings settings,
      LongSupplier now) {
    deleteLeftoverTempFiles(path.getParent());
    if (!Files.exists(path)) {
      return;
    }
    Map<String, TopQueriesRecorder.Snapshot> snapshots;
    boolean redactionMatches;
    try {
      Map<String, Object> root = map(Utils.fromJSON(Files.readAllBytes(path)));
      snapshots = read(root);
      redactionMatches =
          Utils.toJSONString(redaction(settings)).equals(Utils.toJSONString(root.get("redaction")));
    } catch (IOException | RuntimeException e) {
      // not the exception: a parse error message quotes the file content, which holds query params
      log.warn(
          "Query Insights deletes its unreadable restart snapshot {} ({})",
          path,
          e.getClass().getSimpleName());
      delete(path);
      return;
    }
    if (!redactionMatches) {
      log.info(
          "Query Insights discards its restart snapshot {}, it was taken with other redaction settings",
          path);
      delete(path);
      return;
    }
    boolean discarded = false;
    for (Map.Entry<String, TopQueriesRecorder> entry : recorders.entrySet()) {
      TopQueriesRecorder.Snapshot snapshot = snapshots.get(entry.getKey());
      if (snapshot != null
          && !entry
              .getValue()
              .restore(snapshot, r -> GetTopQueries.value(r, entry.getKey()), now.getAsLong())) {
        discarded = true;
      }
    }
    if (discarded) {
      log.info(
          "Query Insights discards its restart snapshot {}, it is too old or used another window size",
          path);
      delete(path);
    }
  }

  private static Map<String, Object> redaction(QueryInsightsSettings settings) {
    Map<String, Object> redaction = new LinkedHashMap<>();
    redaction.put("paramsMaxLength", settings.maxParamsLength());
    redaction.put("paramsHidden", settings.hiddenParams().stream().sorted().toList());
    redaction.put("collectionsExcluded", settings.excludedCollections().stream().sorted().toList());
    return redaction;
  }

  private static void deleteLeftoverTempFiles(Path dir) {
    try (DirectoryStream<Path> leftovers = Files.newDirectoryStream(dir, TEMP_PREFIX + "*.tmp")) {
      for (Path leftover : leftovers) {
        Files.deleteIfExists(leftover);
      }
    } catch (IOException | RuntimeException e) {
      log.warn("Query Insights could not clean up temporary snapshot files in {}", dir, e);
    }
  }

  private static void delete(Path path) {
    try {
      Files.deleteIfExists(path);
    } catch (IOException e) {
      log.warn("Query Insights could not delete {}", path, e);
    }
  }

  private static Map<String, TopQueriesRecorder.Snapshot> read(Map<String, Object> root) {
    Map<String, TopQueriesRecorder.Snapshot> snapshots = new LinkedHashMap<>();
    for (Map.Entry<String, Object> entry : map(root.get("types")).entrySet()) {
      Map<String, Object> type = map(entry.getValue());
      snapshots.put(
          entry.getKey(),
          new TopQueriesRecorder.Snapshot(
              number(type.get("windowMs")),
              number(type.get("currentStart")),
              records(type.get("current")),
              records(type.get("previous")),
              Boolean.TRUE.equals(type.get("currentExported"))));
    }
    return snapshots;
  }

  private static Map<String, Object> toMap(TopQueriesRecorder.Snapshot snapshot) {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("windowMs", snapshot.windowMs());
    map.put("currentStart", snapshot.currentStart());
    map.put("current", snapshot.current().stream().map(TopQueriesSnapshot::toMap).toList());
    map.put("previous", snapshot.previous().stream().map(TopQueriesSnapshot::toMap).toList());
    map.put("currentExported", snapshot.currentExported());
    return map;
  }

  static Map<String, Object> toMap(TopQueryRecord record) {
    Map<String, Object> map = new LinkedHashMap<>();
    map.put("timestamp", record.timestamp);
    map.put("latencyMs", record.latencyMs);
    put(map, "node", record.node);
    put(map, "collection", record.collection);
    put(map, "handler", record.handler);
    put(map, "params", record.params);
    put(map, "paramsTruncated", record.paramsTruncated);
    put(map, "partialResults", record.partialResults);
    put(map, "hits", record.hits);
    put(map, "shards", record.shards);
    put(map, "features", record.features);
    put(map, "user", record.user);
    put(map, "traceId", record.traceId);
    put(map, "error", record.error);
    put(map, "cpuTimeMs", record.cpuTimeMs);
    return map;
  }

  private static void put(Map<String, Object> map, String key, Object value) {
    if (value != null) {
      map.put(key, value);
    }
  }

  private static List<TopQueryRecord> records(Object value) {
    List<TopQueryRecord> records = new ArrayList<>();
    for (Object item : (List<?>) value) {
      Map<String, Object> map = map(item);
      TopQueryRecord record = new TopQueryRecord();
      record.timestamp = number(map.get("timestamp"));
      record.latencyMs = number(map.get("latencyMs"));
      record.node = (String) map.get("node");
      record.collection = (String) map.get("collection");
      record.handler = (String) map.get("handler");
      record.params = (String) map.get("params");
      record.paramsTruncated = (Boolean) map.get("paramsTruncated");
      record.partialResults = (Boolean) map.get("partialResults");
      record.hits = optionalNumber(map.get("hits"));
      Long shards = optionalNumber(map.get("shards"));
      record.shards = shards == null ? null : Math.toIntExact(shards);
      record.features = map.get("features") == null ? null : strings(map.get("features"));
      record.user = (String) map.get("user");
      record.traceId = (String) map.get("traceId");
      record.error = (String) map.get("error");
      record.cpuTimeMs = optionalNumber(map.get("cpuTimeMs"));
      records.add(record);
    }
    return records;
  }

  private static List<String> strings(Object value) {
    List<String> strings = new ArrayList<>();
    for (Object item : (List<?>) value) {
      strings.add((String) item);
    }
    return strings;
  }

  @SuppressWarnings("unchecked")
  private static Map<String, Object> map(Object value) {
    return (Map<String, Object>) value;
  }

  private static long number(Object value) {
    return ((Number) value).longValue();
  }

  private static Long optionalNumber(Object value) {
    return value == null ? null : number(value);
  }
}
