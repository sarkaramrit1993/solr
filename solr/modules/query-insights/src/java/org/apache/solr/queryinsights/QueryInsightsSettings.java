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

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.common.util.EnvUtils;

/**
 * Query Insights settings, read once at startup from {@code solr.queryinsights.*} system
 * properties.
 */
record QueryInsightsSettings(
    Map<String, MetricSettings> metrics,
    int maxParamsLength,
    Set<String> hiddenParams,
    Set<String> excludedCollections) {

  static final String LATENCY = "latency";
  static final String CPU = "cpu";
  private static final String PREFIX = "solr.queryinsights.";
  private static final Set<Integer> WINDOW_MINUTES = Set.of(1, 5, 10, 30);

  record MetricSettings(boolean enabled, int size, long windowMs) {}

  static QueryInsightsSettings fromSystemProperties() {
    Map<String, MetricSettings> metrics = new LinkedHashMap<>();
    for (String type : List.of(LATENCY, CPU)) {
      metrics.put(type, metric(type));
    }
    return new QueryInsightsSettings(
        metrics,
        intInRange("params.max.length", 8192, 0, 1024 * 1024),
        Set.copyOf(EnvUtils.getPropertyAsList(PREFIX + "params.hidden", List.of())),
        Set.copyOf(EnvUtils.getPropertyAsList(PREFIX + "collections.excluded", List.of())));
  }

  private static MetricSettings metric(String type) {
    String windowKey = PREFIX + type + ".window";
    long windowMs;
    try {
      windowMs = parseWindowSize(EnvUtils.getProperty(windowKey, "5m"));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(windowKey + ": " + e.getMessage(), e);
    }
    return new MetricSettings(
        EnvUtils.getPropertyAsBool(PREFIX + type + ".enabled", true),
        intInRange(type + ".size", 10, 1, 100),
        windowMs);
  }

  private static int intInRange(String name, int defaultValue, int min, int max) {
    String key = PREFIX + name;
    String value = EnvUtils.getProperty(key, Integer.toString(defaultValue));
    try {
      int parsed = Integer.parseInt(value.trim());
      if (parsed >= min && parsed <= max) {
        return parsed;
      }
    } catch (NumberFormatException e) {
    }
    throw new IllegalArgumentException(
        key + " must be an integer from " + min + " to " + max + ", got '" + value + "'");
  }

  /** Parses 1m, 5m, 10m, 30m, or whole hours 1h-24h. */
  static long parseWindowSize(String value) {
    String trimmed = value.trim();
    if (trimmed.length() > 1) {
      char unit = trimmed.charAt(trimmed.length() - 1);
      String number = trimmed.substring(0, trimmed.length() - 1);
      if (number.chars().allMatch(Character::isDigit)) {
        int n = Integer.parseInt(number);
        if (unit == 'm' && WINDOW_MINUTES.contains(n)) {
          return TimeUnit.MINUTES.toMillis(n);
        }
        if (unit == 'h' && n >= 1 && n <= 24) {
          return TimeUnit.HOURS.toMillis(n);
        }
      }
    }
    throw new IllegalArgumentException(
        "window size must be 1m, 5m, 10m, 30m, or 1h to 24h, got '" + value + "'");
  }
}
