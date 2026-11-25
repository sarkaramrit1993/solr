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
package org.apache.solr.handler.component;

import java.io.Closeable;
import java.lang.invoke.MethodHandles;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Predicate;
import org.apache.solr.common.params.ShardParams;
import org.apache.solr.common.util.EnvUtils;
import org.apache.solr.core.CoreContainer;
import org.apache.solr.metrics.SolrMetricsContext;
import org.apache.solr.request.SolrQueryRequest;
import org.apache.solr.request.SolrRequestInfo;
import org.apache.solr.response.SolrQueryResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Holds the {@link SearchRequestListener}s of a node and delivers each reported search to them.
 *
 * @lucene.experimental
 */
public class SearchRequestListenerManager implements Closeable {
  private static final Logger log = LoggerFactory.getLogger(MethodHandles.lookup().lookupClass());

  private static final String MARKER = SearchRequestListenerManager.class.getName();

  public static final String QUEUE_SIZE_PROP = "solr.search.listener.queue.size";

  public static final String LOST_METRIC = "solr.search.listener.lost";

  public static final String LOST_METRIC_DESCRIPTION =
      "Searches not delivered to search request listeners";

  static final int DEFAULT_QUEUE_SIZE = 1000;

  static final int MAX_QUEUE_SIZE = 100_000;

  static final long CLOSE_TIMEOUT_MS = 5000;

  // Waking the worker per search costs more than a cheap search; a short pause batches the wakeups.
  static final long BATCH_PAUSE_MS = 1;

  static final long LOST_WARN_INTERVAL_MS = 60_000;

  private record Marker(ResponseBuilder rb) {}

  record Delivery(SearchRequestListener listener, Object captured) {}

  private record Event(SearchRequestInfo info, List<Delivery> deliveries) {}

  private final CopyOnWriteArrayList<SearchRequestListener> listeners =
      new CopyOnWriteArrayList<>();

  private final BlockingQueue<Event> queue;

  private final LongAdder lost = new LongAdder();

  private final AtomicLong lastWarnNanos;

  private volatile boolean closed;

  private Thread worker;

  private SolrMetricsContext metricsContext;

  private boolean lostMetricRegistered;

  public SearchRequestListenerManager() {
    this(configuredQueueSize());
  }

  static int configuredQueueSize() {
    String raw = EnvUtils.getProperty(QUEUE_SIZE_PROP);
    if (raw == null || raw.isBlank()) {
      return DEFAULT_QUEUE_SIZE;
    }
    int size;
    try {
      size = Integer.parseInt(raw.trim());
    } catch (NumberFormatException e) {
      log.warn("Ignoring non-numeric {}='{}', using {}", QUEUE_SIZE_PROP, raw, DEFAULT_QUEUE_SIZE);
      return DEFAULT_QUEUE_SIZE;
    }
    int clamped = Math.max(1, Math.min(MAX_QUEUE_SIZE, size));
    if (clamped != size) {
      log.warn("{}={} is outside 1..{}, using {}", QUEUE_SIZE_PROP, size, MAX_QUEUE_SIZE, clamped);
    }
    return clamped;
  }

  SearchRequestListenerManager(int queueSize) {
    queue = new ArrayBlockingQueue<>(Math.max(1, queueSize));
    lastWarnNanos =
        new AtomicLong(System.nanoTime() - TimeUnit.MILLISECONDS.toNanos(LOST_WARN_INTERVAL_MS));
  }

  int queueCapacity() {
    return queue.size() + queue.remainingCapacity();
  }

  /**
   * Adds a listener, starting the delivery thread on first use.
   *
   * @throws IllegalStateException if this manager is closed
   */
  public synchronized void add(SearchRequestListener listener) {
    if (closed) {
      throw new IllegalStateException("SearchRequestListenerManager is closed");
    }
    listeners.addIfAbsent(listener);
    if (worker == null) {
      worker = new Thread(this::deliver, "searchRequestListener");
      worker.setDaemon(true);
      worker.start();
    }
    registerLostMetric();
  }

  /** Sets where the {@link #LOST_METRIC} is registered, once the first listener is added. */
  public synchronized void setMetricsContext(SolrMetricsContext context) {
    metricsContext = context;
    registerLostMetric();
  }

  private void registerLostMetric() {
    if (metricsContext != null && !lostMetricRegistered && !listeners.isEmpty()) {
      lostMetricRegistered = true;
      metricsContext.observableLongCounter(
          LOST_METRIC, LOST_METRIC_DESCRIPTION, measurement -> measurement.record(lost()));
    }
  }

  public boolean remove(SearchRequestListener listener) {
    return listeners.remove(listener);
  }

  public boolean hasListeners() {
    return !listeners.isEmpty();
  }

  static void mark(SolrQueryRequest req, ResponseBuilder rb) {
    req.getContext().put(MARKER, new Marker(rb));
  }

  /**
   * Marks {@code req} for reporting if it is a top-level search whose handler accepts it. Never
   * throws.
   */
  @SuppressWarnings("ReferenceEquality") // rb must belong to this exact request
  static void maybeMark(SolrQueryRequest req, Predicate<SolrQueryRequest> handlerReports) {
    try {
      CoreContainer cc = req.getCoreContainer();
      if (cc == null
          || !cc.getSearchRequestListenerManager().hasListeners()
          || SolrRequestInfo.isNestedRequest()
          || req.getParams().getBool(ShardParams.IS_SHARD, false)) {
        return;
      }
      SolrRequestInfo requestInfo = SolrRequestInfo.getRequestInfo();
      ResponseBuilder rb = requestInfo == null ? null : requestInfo.getResponseBuilder();
      if (req.getPath() == null || !handlerReports.test(req) || rb == null || rb.req != req) {
        return;
      }
      mark(req, rb);
    } catch (Throwable t) {
      log.warn("SearchRequestListener could not mark a search: {}", t.getClass().getName());
    }
  }

  /**
   * Reports {@code req} to the listeners if a {@link SearchHandler} marked it. Called once the
   * response header has its status and QTime.
   */
  public void afterResponse(SolrQueryRequest req, SolrQueryResponse rsp) {
    if (!hasListeners()) {
      return;
    }
    try {
      report(req, rsp);
    } catch (Throwable t) {
      log.warn("SearchRequestListener could not report a search: {}", t.getClass().getName());
    }
  }

  private void report(SolrQueryRequest req, SolrQueryResponse rsp) {
    if (!(req.getContext().remove(MARKER) instanceof Marker marker)) {
      return;
    }
    if (closed) {
      lost.increment();
      return;
    }
    SearchRequestInfo info = SearchRequestInfo.from(req, rsp, marker.rb());
    List<Delivery> deliveries = null;
    for (SearchRequestListener listener : listeners) {
      Object captured;
      try {
        captured = listener.capture(info, req, rsp, marker.rb());
      } catch (Throwable t) {
        log.warn(
            "SearchRequestListener {} capture failed: {}",
            listener.getClass().getName(),
            t.getClass().getName());
        continue;
      }
      if (captured != null) {
        if (deliveries == null) {
          deliveries = new ArrayList<>(listeners.size());
        }
        deliveries.add(new Delivery(listener, captured));
      }
    }
    if (deliveries != null) {
      offer(info, deliveries);
    }
  }

  void offer(SearchRequestInfo info, List<Delivery> deliveries) {
    Event event = new Event(info, deliveries);
    if (closed) {
      lost.increment();
    } else if (!queue.offer(event)) {
      lost.increment();
      warnLost();
    } else if (closed && queue.remove(event)) {
      lost.increment();
    }
  }

  private void warnLost() {
    long last = lastWarnNanos.get();
    long now = System.nanoTime();
    if (now - last >= TimeUnit.MILLISECONDS.toNanos(LOST_WARN_INTERVAL_MS)
        && lastWarnNanos.compareAndSet(last, now)) {
      log.warn(
          "SearchRequestListener queue is full, {} searches not delivered so far; see {}",
          lost.sum(),
          QUEUE_SIZE_PROP);
    }
  }

  private void deliver() {
    List<Event> batch = new ArrayList<>();
    while (!closed) {
      try {
        batch.add(queue.take());
        queue.drainTo(batch);
        for (Event event : batch) {
          deliver(event);
        }
        batch.clear();
        Thread.sleep(BATCH_PAUSE_MS);
      } catch (InterruptedException e) {
        continue;
      } catch (Throwable t) {
        batch.clear();
        log.warn("SearchRequestListener delivery failed: {}", t.getClass().getName());
      }
    }
  }

  private void deliver(Event event) {
    for (Delivery delivery : event.deliveries()) {
      if (closed) {
        lost.increment();
        return;
      }
      SearchRequestListener listener = delivery.listener();
      try {
        if (listeners.contains(listener)) {
          listener.onRequestEnd(event.info(), delivery.captured());
        }
      } catch (Throwable t) {
        log.warn(
            "SearchRequestListener {} failed: {}",
            listener.getClass().getName(),
            t.getClass().getName());
      }
    }
  }

  /** The number of searches not delivered because the queue was full or the node was closing. */
  public long lost() {
    return lost.sum();
  }

  synchronized Thread worker() {
    return worker;
  }

  /**
   * Stops the delivery thread, waiting up to {@link #CLOSE_TIMEOUT_MS} for the listener call in
   * progress. Queued searches are discarded and counted in {@link #lost()}.
   */
  @Override
  public void close() {
    Thread thread;
    synchronized (this) {
      if (closed) {
        return;
      }
      closed = true;
      thread = worker;
    }
    if (thread != null) {
      thread.interrupt();
      try {
        thread.join(CLOSE_TIMEOUT_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }
    List<Event> discarded = new ArrayList<>();
    queue.drainTo(discarded);
    lost.add(discarded.size());
  }
}
