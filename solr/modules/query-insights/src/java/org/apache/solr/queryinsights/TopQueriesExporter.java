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

import java.lang.invoke.MethodHandles;
import java.util.LinkedHashMap;
import java.util.Map;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.util.Utils;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Writes the entries of a closed window to the {@code org.apache.solr.queryinsights.export} logger,
 * one JSON line each. Never throws: a failing appender must not reach the search path.
 */
final class TopQueriesExporter {
  static final String LOGGER_NAME = "org.apache.solr.queryinsights.export";

  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());
  private final Logger exportLog = LoggerFactory.getLogger(LOGGER_NAME);

  void export(String type, TopQueriesRecorder.Window window) {
    try {
      for (TopQueryRecord record : window.records()) {
        Map<String, Object> line = new LinkedHashMap<>(TopQueriesSnapshot.toMap(record));
        line.put("type", type);
        line.put("windowStart", window.start());
        exportLog.info(Utils.toJSONString(line, -1));
      }
    } catch (RuntimeException e) {
      log.warn(
          "Query Insights could not export the {} window starting at {}: {}",
          type,
          window.start(),
          e.getClass().getName());
    }
  }
}
