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
package org.apache.solr.client.api.model;

import com.fasterxml.jackson.annotation.JsonProperty;
import java.util.List;

/**
 * A search recorded by Query Insights.
 *
 * @lucene.experimental
 */
public class TopQueryRecord {
  @JsonProperty public long timestamp;
  @JsonProperty public String node;
  @JsonProperty public String collection;
  @JsonProperty public String handler;
  @JsonProperty public String params;
  @JsonProperty public Boolean paramsTruncated;
  @JsonProperty public Boolean partialResults;
  @JsonProperty public Long hits;
  @JsonProperty public Integer shards;
  @JsonProperty public List<String> features;
  @JsonProperty public String user;
  @JsonProperty public String traceId;
  @JsonProperty public String error;
  @JsonProperty public long latencyMs;
  @JsonProperty public Long cpuTimeMs;
}
