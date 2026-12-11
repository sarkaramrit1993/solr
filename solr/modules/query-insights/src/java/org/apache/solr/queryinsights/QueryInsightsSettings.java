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

import java.util.Arrays;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.common.util.EnvUtils;

/**
 * Query Insights settings, read from {@code solr.queryinsights.*} system properties and, at
 * runtime, from {@code ext.queryInsights.*} cluster properties.
 */
record QueryInsightsSettings(
    Map<String, MetricSettings> metrics,
    int maxParamsLength,
    Set<String> hiddenParams,
    Set<String> excludedCollections,
    boolean snapshotEnabled,
    boolean exportLogEnabled) {

  static final String LATENCY = "latency";
  static final String CPU = "cpu";
  private static final String PREFIX = "solr.queryinsights.";
  private static final String CLUSTER_PREFIX = "ext.queryInsights.";
  private static final Set<String> RUNTIME_KEYS =
      Set.of(
          "enabled",
          "latency.enabled",
          "latency.size",
          "latency.window",
          "cpu.enabled",
          "cpu.size",
          "cpu.window",
          "params.max.length",
          "params.hidden",
          "collections.excluded",
          "snapshot.enabled",
          "export.log.enabled");
  private static final Set<Integer> WINDOW_MINUTES = Set.of(1, 5, 10, 30);

  record MetricSettings(boolean enabled, int size, long windowMs) {}

  static boolean isKnownKey(String name) {
    return RUNTIME_KEYS.contains(name);
  }

  static QueryInsightsSettings fromSystemProperties() {
    return resolve(Map.of());
  }

  /**
   * Settings where a key of {@code overrides}, such as {@code latency.size}, wins over the matching
   * {@code solr.queryinsights.*} system property.
   */
  static QueryInsightsSettings resolve(Map<String, String> overrides) {
    Map<String, MetricSettings> metrics = new LinkedHashMap<>();
    for (String type : List.of(LATENCY, CPU)) {
      metrics.put(type, metric(type, overrides));
    }
    return new QueryInsightsSettings(
        metrics,
        intInRange("params.max.length", 8192, 0, 1024 * 1024, overrides),
        Set.copyOf(list("params.hidden", overrides)),
        Set.copyOf(list("collections.excluded", overrides)),
        bool("snapshot.enabled", false, overrides),
        bool("export.log.enabled", false, overrides));
  }

  private static MetricSettings metric(String type, Map<String, String> overrides) {
    String windowKey = sourceKey(type + ".window", overrides);
    long windowMs;
    try {
      windowMs = parseWindowSize(value(type + ".window", "5m", overrides));
    } catch (IllegalArgumentException e) {
      throw new IllegalArgumentException(windowKey + ": " + e.getMessage(), e);
    }
    return new MetricSettings(
        bool(type + ".enabled", true, overrides),
        intInRange(type + ".size", 10, 1, 100, overrides),
        windowMs);
  }

  private static String sourceKey(String name, Map<String, String> overrides) {
    return (overrides.containsKey(name) ? CLUSTER_PREFIX : PREFIX) + name;
  }

  private static String value(String name, String defaultValue, Map<String, String> overrides) {
    String override = overrides.get(name);
    return override != null ? override : EnvUtils.getProperty(PREFIX + name, defaultValue);
  }

  private static boolean bool(String name, boolean defaultValue, Map<String, String> overrides) {
    String override = overrides.get(name);
    if (override == null) {
      return EnvUtils.getPropertyAsBool(PREFIX + name, defaultValue);
    }
    String trimmed = override.trim();
    if (trimmed.equalsIgnoreCase("true") || trimmed.equalsIgnoreCase("false")) {
      return Boolean.parseBoolean(trimmed);
    }
    throw new IllegalArgumentException(
        CLUSTER_PREFIX + name + " must be true or false, got '" + override + "'");
  }

  private static List<String> list(String name, Map<String, String> overrides) {
    String override = overrides.get(name);
    if (override == null) {
      return EnvUtils.getPropertyAsList(PREFIX + name, List.of());
    }
    return Arrays.stream(override.split(","))
        .map(String::trim)
        .filter(item -> !item.isEmpty())
        .toList();
  }

  private static int intInRange(
      String name, int defaultValue, int min, int max, Map<String, String> overrides) {
    String key = sourceKey(name, overrides);
    String value = value(name, Integer.toString(defaultValue), overrides);
    Integer parsed = parseInt(value);
    if (parsed != null && parsed >= min && parsed <= max) {
      return parsed;
    }
    throw new IllegalArgumentException(
        key + " must be an integer from " + min + " to " + max + ", got '" + value + "'");
  }

  private static Integer parseInt(String value) {
    try {
      return Integer.valueOf(value.trim());
    } catch (NumberFormatException e) {
      return null;
    }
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
