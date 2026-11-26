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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import org.apache.solr.SolrTestCase;
import org.apache.solr.common.util.EnvUtils;
import org.junit.Test;

public class QueryInsightsSettingsTest extends SolrTestCase {

  @Test
  public void testDefaults() {
    QueryInsightsSettings settings = QueryInsightsSettings.fromSystemProperties();
    for (QueryInsightsSettings.MetricSettings metric : settings.metrics().values()) {
      assertTrue(metric.enabled());
      assertEquals(10, metric.size());
      assertEquals(TimeUnit.MINUTES.toMillis(5), metric.windowMs());
    }
    assertEquals(8192, settings.maxParamsLength());
    assertEquals(Set.of(), settings.hiddenParams());
    assertEquals(Set.of(), settings.excludedCollections());
  }

  @Test
  public void testOverrides() {
    System.setProperty("solr.queryinsights.cpu.enabled", "false");
    System.setProperty("solr.queryinsights.latency.size", "100");
    System.setProperty("solr.queryinsights.latency.window", "24h");
    System.setProperty("solr.queryinsights.params.max.length", "0");
    System.setProperty("solr.queryinsights.params.hidden", "fq, secret");
    System.setProperty("solr.queryinsights.collections.excluded", "logs");
    QueryInsightsSettings settings = QueryInsightsSettings.fromSystemProperties();
    assertFalse(settings.metrics().get("cpu").enabled());
    assertEquals(100, settings.metrics().get("latency").size());
    assertEquals(TimeUnit.HOURS.toMillis(24), settings.metrics().get("latency").windowMs());
    assertEquals(0, settings.maxParamsLength());
    assertEquals(Set.of("fq", "secret"), settings.hiddenParams());
    assertEquals(Set.of("logs"), settings.excludedCollections());
  }

  @Test
  public void testDottedNamesRead() {
    System.setProperty("solr.queryinsights.latency.size", "7");
    assertEquals(7, QueryInsightsSettings.fromSystemProperties().metrics().get("latency").size());
  }

  @Test
  public void testClusterPropertyBeatsSystemProperty() {
    System.setProperty("solr.queryinsights.latency.size", "7");
    QueryInsightsSettings settings = QueryInsightsSettings.resolve(Map.of("latency.size", "2"));
    assertEquals(2, settings.metrics().get("latency").size());
    assertEquals(7, QueryInsightsSettings.resolve(Map.of()).metrics().get("latency").size());
  }

  @Test
  public void testClusterPropertyListsAndBooleans() {
    QueryInsightsSettings settings =
        QueryInsightsSettings.resolve(
            Map.of("params.hidden", "fq, secret", "cpu.enabled", "false", "latency.window", "1h"));
    assertEquals(Set.of("fq", "secret"), settings.hiddenParams());
    assertFalse(settings.metrics().get("cpu").enabled());
    assertEquals(TimeUnit.HOURS.toMillis(1), settings.metrics().get("latency").windowMs());
    expectThrows(
        IllegalArgumentException.class,
        () -> QueryInsightsSettings.resolve(Map.of("cpu.enabled", "maybe")));
    expectThrows(
        IllegalArgumentException.class,
        () -> QueryInsightsSettings.resolve(Map.of("latency.window", "7m")));
  }

  @Test
  public void testEnvVarMapsToSystemProperty() {
    assertEquals(
        "solr.queryinsights.latency.size", EnvNames.sysprop("SOLR_QUERYINSIGHTS_LATENCY_SIZE"));
  }

  private static class EnvNames extends EnvUtils {
    static String sysprop(String envName) {
      return envNameToSyspropName(envName);
    }
  }

  @Test
  public void testWindowSizes() {
    for (String valid : new String[] {"1m", "5m", "10m", "30m", "1h", "7h", "24h"}) {
      QueryInsightsSettings.parseWindowSize(valid);
    }
    for (String invalid : new String[] {"2m", "60m", "0h", "25h", "5", "5s", "", "h"}) {
      expectThrows(
          IllegalArgumentException.class, () -> QueryInsightsSettings.parseWindowSize(invalid));
    }
  }

  @Test
  public void testSizeTooSmall() {
    assertInvalid("solr.queryinsights.latency.size", "0");
  }

  @Test
  public void testSizeTooLarge() {
    assertInvalid("solr.queryinsights.cpu.size", "101");
  }

  @Test
  public void testInvalidOverrideNamesClusterProperty() {
    for (String[] bad :
        new String[][] {{"latency.size", "0"}, {"latency.window", "2m"}, {"cpu.enabled", "x"}}) {
      IllegalArgumentException e =
          expectThrows(
              IllegalArgumentException.class,
              () -> QueryInsightsSettings.resolve(Map.of(bad[0], bad[1])));
      assertTrue(e.getMessage(), e.getMessage().startsWith("ext.queryInsights." + bad[0]));
    }
  }

  @Test
  public void testWindowInvalid() {
    assertInvalid("solr.queryinsights.cpu.window", "2m");
  }

  @Test
  public void testMaxLengthNegative() {
    assertInvalid("solr.queryinsights.params.max.length", "-1");
  }

  @Test
  public void testMaxLengthTooLarge() {
    assertInvalid("solr.queryinsights.params.max.length", "1048577");
  }

  private void assertInvalid(String property, String value) {
    System.setProperty(property, value);
    IllegalArgumentException e =
        expectThrows(IllegalArgumentException.class, QueryInsightsSettings::fromSystemProperties);
    assertTrue(e.getMessage(), e.getMessage().contains(property));
  }
}
