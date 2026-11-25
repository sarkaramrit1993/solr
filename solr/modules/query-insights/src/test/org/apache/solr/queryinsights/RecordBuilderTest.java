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

import java.util.List;
import org.apache.solr.SolrTestCase;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.params.ModifiableSolrParams;
import org.apache.solr.handler.component.SearchRequestInfo;
import org.apache.solr.request.SolrQueryRequestBase;
import org.junit.Test;

public class RecordBuilderTest extends SolrTestCase {

  private static SearchRequestInfo info(Long cpuTimeMs, Throwable failure) {
    return new SearchRequestInfo(
        "/select",
        null,
        "core1",
        "alice",
        null,
        0L,
        42,
        cpuTimeMs,
        3L,
        2,
        failure == null ? null : failure.getClass().getName(),
        failure == null ? null : failure.getMessage(),
        false);
  }

  private static TopQueryRecord build(SearchRequestInfo info, ModifiableSolrParams params) {
    return new RecordBuilder(QueryInsightsSettings.fromSystemProperties(), "node1")
        .build(info, new SolrQueryRequestBase(null, params) {}, null, 1234L);
  }

  private static TopQueryRecord build(ModifiableSolrParams params, Throwable failure) {
    return build(info(7L, failure), params);
  }

  private static ModifiableSolrParams params(String... kv) {
    ModifiableSolrParams params = new ModifiableSolrParams();
    for (int i = 0; i < kv.length; i += 2) {
      params.add(kv[i], kv[i + 1]);
    }
    return params;
  }

  @Test
  public void testFields() {
    TopQueryRecord record = build(params("q", "title:phone", "rows", "10"), null);
    assertEquals("node1", record.node);
    assertEquals("/select", record.handler);
    assertEquals("q=title:phone&rows=10", record.params);
    assertNull(record.paramsTruncated);
    assertNull(record.partialResults);
    assertEquals(Long.valueOf(3), record.hits);
    assertEquals(Integer.valueOf(2), record.shards);
    assertEquals("alice", record.user);
    assertEquals("core1", record.collection);
    assertEquals(42, record.latencyMs);
    assertEquals(Long.valueOf(7), record.cpuTimeMs);
    assertEquals(List.of(), record.features);
    assertNull(record.error);
    assertEquals(1234L, record.timestamp);
  }

  @Test
  public void testCollectionPreferredOverCore() {
    SearchRequestInfo info =
        new SearchRequestInfo(
            "/select", "products", "core1", null, null, 0L, 42, null, 3L, 2, null, null, false);
    assertEquals("products", RecordBuilder.collection(info));
  }

  @Test
  public void testPartialResults() {
    SearchRequestInfo info =
        new SearchRequestInfo(
            "/select", null, "core1", null, null, 0L, 42, null, 3L, 2, null, null, true);
    assertEquals(Boolean.TRUE, build(info, params("q", "a")).partialResults);
  }

  @Test
  public void testCpuNullWhenNotMeasured() {
    TopQueryRecord record = build(info(null, null), params("q", "a"));
    assertEquals(42, record.latencyMs);
    assertNull(record.cpuTimeMs);
  }

  @Test
  public void testHiddenParamsRedacted() {
    System.setProperty("solr.queryinsights.params.hidden", "fq,secret");
    TopQueryRecord record =
        build(params("q", "a", "fq", "x", "fq", "y", "secret", "s", "rows", "1"), null);
    assertEquals("q=a&fq=--REDACTED--&fq=--REDACTED--&secret=--REDACTED--&rows=1", record.params);
  }

  private static String jsonParam(String json) {
    return new ModifiableSolrParams().set("json", json).toString();
  }

  @Test
  public void testHiddenNameRedactedInJsonBody() {
    System.setProperty("solr.queryinsights.params.hidden", "query,password");
    String body =
        "{\"query\":\"secret terms\",\"limit\":5,"
            + "\"params\":{\"password\":\"hunter2\",\"rows\":\"3\"},"
            + "\"filter\":[{\"password\":{\"a\":1}}]}";
    String expected =
        "{\"query\":\"--REDACTED--\",\"limit\":5,"
            + "\"params\":{\"password\":\"--REDACTED--\",\"rows\":\"3\"},"
            + "\"filter\":[{\"password\":\"--REDACTED--\"}]}";
    TopQueryRecord record = build(params("json", body), null);
    assertEquals(jsonParam(expected), record.params);
    assertFalse(record.params.contains("hunter2"));
  }

  @Test
  public void testUnparseableJsonBodyRedactedWhole() {
    System.setProperty("solr.queryinsights.params.hidden", "password");
    TopQueryRecord record = build(params("json", "{\"query\":\"x\", oops"), null);
    assertEquals("json=--REDACTED--", record.params);
  }

  @Test
  public void testJsonBodyUnchangedWithoutHiddenNames() {
    String body = "{ \"query\" : \"x\" }";
    assertEquals(jsonParam(body), build(params("json", body), null).params);
  }

  @Test
  public void testJsonBodyUnchangedWhenNoHiddenNameInIt() {
    System.setProperty("solr.queryinsights.params.hidden", "password");
    String body = "{ \"query\" : \"x\" }";
    assertEquals(jsonParam(body), build(params("json", body), null).params);
  }

  @Test
  public void testHiddenNameRedactedInJsonDotParam() {
    System.setProperty("solr.queryinsights.params.hidden", "password");
    TopQueryRecord record =
        build(params("json.facet", "{\"f\":{\"type\":\"terms\",\"password\":\"hunter2\"}}"), null);
    assertEquals(
        new ModifiableSolrParams()
            .set("json.facet", "{\"f\":{\"type\":\"terms\",\"password\":\"--REDACTED--\"}}")
            .toString(),
        record.params);
  }

  @Test
  public void testScalarAndUnparseableJsonDotParamsUnchanged() {
    System.setProperty("solr.queryinsights.params.hidden", "password");
    ModifiableSolrParams params =
        params("json.query", "title:foo", "json.filter", "{!terms f=id}a,b");
    assertEquals(params.toString(), build(params, null).params);
  }

  @Test
  public void testJsonDotParamHiddenWholeWins() {
    System.setProperty("solr.queryinsights.params.hidden", "json.facet");
    assertEquals("json.facet=--REDACTED--", build(params("json.facet", "{\"a\":1}"), null).params);
  }

  @Test
  public void testJsonParamHiddenWholeWins() {
    System.setProperty("solr.queryinsights.params.hidden", "json,password");
    assertEquals("json=--REDACTED--", build(params("json", "not json"), null).params);
  }

  @Test
  public void testSpecialCharsEncoded() {
    assertEquals("q=a%26b%3Dc+d", build(params("q", "a&b=c d"), null).params);
  }

  @Test
  public void testParamsTruncated() {
    System.setProperty("solr.queryinsights.params.max.length", "5");
    TopQueryRecord record = build(params("q", "title:phone"), null);
    assertEquals("q=tit", record.params);
    assertEquals(Boolean.TRUE, record.paramsTruncated);
  }

  @Test
  public void testParamsTruncatedBeforeSplitEscapeOrSurrogate() {
    System.setProperty("solr.queryinsights.params.max.length", "5");
    assertEquals("q=a", build(params("q", "a&b"), null).params);
    System.setProperty("solr.queryinsights.params.max.length", "6");
    assertEquals("q=a%26", build(params("q", "a&b"), null).params);
    System.setProperty("solr.queryinsights.params.max.length", "4");
    assertEquals("q=a", build(params("q", "a😀"), null).params);
    System.setProperty("solr.queryinsights.params.max.length", "1");
    assertEquals("q", build(params("q", "a"), null).params);
    assertEquals("", build(params("%", "a"), null).params);
  }

  @Test
  public void testParamsDroppedWhenMaxSourceLengthZero() {
    System.setProperty("solr.queryinsights.params.max.length", "0");
    TopQueryRecord record = build(params("q", "title:phone"), null);
    assertNull(record.params);
    assertEquals(Boolean.TRUE, record.paramsTruncated);
  }

  @Test
  public void testParamSetFeature() {
    TopQueryRecord record = build(params("q", "a", "useParams", "p1"), null);
    assertEquals(List.of("paramset"), record.features);
  }

  @Test
  public void testErrorCapped() {
    TopQueryRecord record = build(params("q", "a"), new IllegalStateException("x".repeat(1000)));
    assertEquals(256, record.error.length());
    assertTrue(record.error.startsWith("java.lang.IllegalStateException: xxx"));
  }

  @Test
  public void testErrorMessageDroppedWhenParamsHidden() {
    System.setProperty("solr.queryinsights.params.hidden", "fq");
    TopQueryRecord record =
        build(params("fq", "ssn:1"), new IllegalStateException("Cannot parse 'ssn:1'"));
    assertEquals(IllegalStateException.class.getName(), record.error);
  }

  @Test
  public void testErrorMessageDroppedWhenParamsDropped() {
    System.setProperty("solr.queryinsights.params.max.length", "0");
    TopQueryRecord record =
        build(params("q", "ssn:1"), new IllegalStateException("Cannot parse 'ssn:1'"));
    assertEquals(IllegalStateException.class.getName(), record.error);
  }
}
