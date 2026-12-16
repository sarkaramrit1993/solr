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

import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.PriorityQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;
import java.util.function.LongSupplier;
import java.util.function.ToLongFunction;
import org.apache.solr.client.api.model.TopQueryRecord;
import org.apache.solr.common.util.TimeSource;

/**
 * Keeps the top N records by one measurement, in clock-aligned windows. Keeps the current and the
 * immediately preceding window.
 *
 * @lucene.experimental
 */
public final class TopQueriesRecorder {
  private static final long HOUR = TimeUnit.HOURS.toMillis(1);
  private static final long DAY = TimeUnit.DAYS.toMillis(1);

  /** One recorder's content, as written to and read from the restart snapshot. */
  record Snapshot(
      long windowMs,
      long currentStart,
      List<TopQueryRecord> current,
      List<TopQueryRecord> previous,
      boolean currentExported) {}

  /** A window that has ended, its records largest first. */
  record Window(long start, List<TopQueryRecord> records) {}

  private record Entry(long value, long seq, TopQueryRecord record) {}

  private static final Comparator<Entry> SMALLEST_FIRST =
      Comparator.comparingLong(Entry::value).thenComparing(Entry::seq, Comparator.reverseOrder());
  private static final Comparator<Entry> LARGEST_FIRST = SMALLEST_FIRST.reversed();

  private final int topNSize;
  private final long windowMs;
  private final LongSupplier clock;
  private final Consumer<Window> onClosed;
  private final LongAdder recorded;

  private final PriorityQueue<Entry> current = new PriorityQueue<>(SMALLEST_FIRST);
  private List<Entry> previous = List.of();
  private long seq;
  private long exportedUpTo;
  private volatile long windowStart = Long.MIN_VALUE;
  private volatile long windowEnd = Long.MIN_VALUE;
  private volatile long threshold = Long.MIN_VALUE;
  private volatile long windowMax;

  TopQueriesRecorder(int topNSize, long windowMs) {
    this(topNSize, windowMs, TopQueriesRecorder::nowMs);
  }

  TopQueriesRecorder(int topNSize, long windowMs, LongSupplier clock) {
    this(topNSize, windowMs, clock, window -> {}, new LongAdder());
  }

  /**
   * @param onClosed receives each window once, from the thread that rotated it, outside the lock
   * @param recorded counts the records that entered the ranking
   */
  TopQueriesRecorder(
      int topNSize,
      long windowMs,
      LongSupplier clock,
      Consumer<Window> onClosed,
      LongAdder recorded) {
    this.topNSize = topNSize;
    this.windowMs = windowMs;
    this.clock = clock;
    this.onClosed = onClosed;
    this.recorded = recorded;
  }

  int size() {
    return topNSize;
  }

  long windowMs() {
    return windowMs;
  }

  /**
   * Whether a search with this value could enter the ranking; a passed window boundary resets it.
   */
  boolean wouldQualify(long value, long nowMs) {
    return outsideWindow(nowMs) || value > threshold;
  }

  /**
   * Records a search captured in the window starting at {@code windowStartMs}. A search whose
   * window is no longer the current one is dropped.
   */
  void record(long value, long windowStartMs, TopQueryRecord record) {
    long now = clock.getAsLong();
    if (outsideWindow(now)) {
      export(rotate(now));
    }
    if (windowStartMs != windowStart || value <= threshold) {
      return;
    }
    Window closed;
    synchronized (this) {
      closed = outsideWindow(now) ? rotate(now) : null;
      if (windowStartMs == windowStart
          && (current.size() < topNSize || value > current.peek().value())) {
        add(new Entry(value, seq++, record));
        recorded.increment();
      }
    }
    export(closed);
  }

  List<TopQueryRecord> topQueries(long nowMs) {
    Window closed = null;
    List<Entry> entries;
    synchronized (this) {
      if (outsideWindow(nowMs)) {
        closed = rotate(nowMs);
      }
      entries = new ArrayList<>(previous);
      entries.addAll(current);
    }
    export(closed);
    entries.sort(LARGEST_FIRST);
    return entries.stream().map(Entry::record).toList();
  }

  /**
   * Exports the entries of the current window that were not exported yet, so a node that shuts down
   * does not lose its last window.
   */
  void exportCurrent() {
    Window unexported;
    synchronized (this) {
      unexported = window(windowStart);
      exportedUpTo = seq;
    }
    export(unexported);
  }

  /** The largest value in the current window, or 0 when the window has ended. */
  long windowMax(long nowMs) {
    return outsideWindow(nowMs) ? 0 : windowMax;
  }

  private void export(Window closed) {
    if (closed != null) {
      onClosed.accept(closed);
    }
  }

  private boolean outsideWindow(long nowMs) {
    return nowMs >= windowEnd || nowMs < windowStart;
  }

  /** Moves to the window containing {@code nowMs}, returning the one it closed, if it held any. */
  private synchronized Window rotate(long nowMs) {
    if (!outsideWindow(nowMs)) {
      return null;
    }
    Window closed = window(windowStart);
    long start = windowStart(nowMs, windowMs);
    previous = start == windowEnd ? List.copyOf(current) : List.of();
    current.clear();
    // written before windowEnd so unlocked readers never see the old threshold or window start
    threshold = Long.MIN_VALUE;
    windowMax = 0;
    windowStart = start;
    windowEnd = endOf(start);
    return closed;
  }

  private synchronized Window window(long start) {
    List<TopQueryRecord> records =
        current.stream()
            .filter(entry -> entry.seq() >= exportedUpTo)
            .sorted(LARGEST_FIRST)
            .map(Entry::record)
            .toList();
    return records.isEmpty() ? null : new Window(start, records);
  }

  private long endOf(long start) {
    long period = windowMs < HOUR ? HOUR : DAY;
    return Math.min(start + windowMs, start - Math.floorMod(start, period) + period);
  }

  /** The records of both windows, or {@code null} while nothing has been recorded. */
  synchronized Snapshot snapshot() {
    if (windowStart == Long.MIN_VALUE) {
      return null;
    }
    return new Snapshot(
        windowMs,
        windowStart,
        current.stream().sorted(LARGEST_FIRST).map(Entry::record).toList(),
        previous.stream().map(Entry::record).toList(),
        !current.isEmpty() && current.stream().allMatch(entry -> entry.seq() < exportedUpTo));
  }

  /**
   * Loads a snapshot into a recorder that has recorded nothing yet. The snapshot's current window
   * must be the current one (both windows are kept) or the one just before it (it becomes the
   * previous window).
   *
   * @return false when the snapshot is too old or was taken with another window size
   */
  synchronized boolean restore(
      Snapshot snapshot, ToLongFunction<TopQueryRecord> value, long nowMs) {
    if (snapshot.windowMs() != windowMs || windowStart != Long.MIN_VALUE) {
      return false;
    }
    long start = windowStart(nowMs, windowMs);
    List<Entry> restoredCurrent = entries(snapshot.current(), value);
    List<Entry> restoredPrevious = entries(snapshot.previous(), value);
    if (start == snapshot.currentStart()) {
      previous = restoredPrevious;
      restoredCurrent.forEach(this::add);
      if (snapshot.currentExported()) {
        exportedUpTo = seq;
      }
    } else if (start == endOf(snapshot.currentStart())) {
      previous = restoredCurrent;
    } else {
      return false;
    }
    windowStart = start;
    windowEnd = endOf(start);
    return true;
  }

  private List<Entry> entries(List<TopQueryRecord> records, ToLongFunction<TopQueryRecord> value) {
    return records.stream()
        .map(record -> new Entry(value.applyAsLong(record), seq++, record))
        .sorted(LARGEST_FIRST)
        .limit(topNSize)
        .toList();
  }

  private void add(Entry entry) {
    current.add(entry);
    windowMax = Math.max(windowMax, entry.value());
    if (current.size() > topNSize) {
      current.poll();
    }
    if (current.size() == topNSize) {
      threshold = current.peek().value();
    }
  }

  static long nowMs() {
    return TimeUnit.NANOSECONDS.toMillis(TimeSource.CURRENT_TIME.getEpochTimeNs());
  }

  /**
   * Start of the window containing {@code t}: windows shorter than an hour are aligned to the hour,
   * longer ones to the UTC day.
   */
  static long windowStart(long t, long windowMs) {
    long period = windowMs < HOUR ? HOUR : DAY;
    long base = t - Math.floorMod(t, period);
    return base + (t - base) / windowMs * windowMs;
  }
}
