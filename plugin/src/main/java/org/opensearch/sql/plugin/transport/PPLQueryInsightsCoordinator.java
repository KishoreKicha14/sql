/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.transport;

import java.util.Optional;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import org.apache.logging.log4j.LogManager;
import org.apache.logging.log4j.Logger;
import org.opensearch.action.support.ContextPreservingActionListener;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.util.concurrent.ThreadContext;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.NotifyOnceListener;
import org.opensearch.sql.job.QueryProgress;
import org.opensearch.sql.job.QueryResult;
import org.opensearch.sql.job.QueryRunner;
import org.opensearch.sql.ppl.QueryInsightsMetadata;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

/**
 * Records PPL queries in Query Insights Top N. {@link TransportPPLQueryAction} picks the route a
 * query takes; on the routes that record, this class does the rest. It reads the setting that turns
 * recording on, keeps on the task what the record reports, stamps the parent marker the query's
 * searches carry, and sends the record once the task is done, or for an async submission, once its
 * job is (see {@link #recordedJob}).
 */
final class PPLQueryInsightsCoordinator {

  private static final Logger LOG = LogManager.getLogger(PPLQueryInsightsCoordinator.class);

  /**
   * Toggle for recording PPL queries into Query Insights. Registered by the Query Insights plugin
   * ({@code QueryInsightsSettings.TOP_N_PPL_QUERIES_ENABLED}, default true).
   */
  static final String RECORDING_ENABLED_KEY = "search.insights.top_queries.ppl.enabled";

  /** Security plugin's authenticated-user transient ({@code name|backendroles|roles|...}). */
  private static final String SECURITY_USER_INFO_TRANSIENT = "_opendistro_security_user_info";

  private final ClusterService clusterService;
  private final TransportService transportService;
  private final ThreadPool threadPool;

  PPLQueryInsightsCoordinator(
      ClusterService clusterService, TransportService transportService, ThreadPool threadPool) {
    this.clusterService = clusterService;
    this.transportService = transportService;
    this.threadPool = threadPool;
  }

  /**
   * Whether the query running as {@code task} is recorded: it is this plugin's PPL task, Query
   * Insights is installed, and the toggle is on. Disabled on any failure.
   */
  boolean isEnabledFor(PPLQueryTask task) {
    if (task == null) {
      return false;
    }
    try {
      Setting<?> setting = clusterService.getClusterSettings().get(RECORDING_ENABLED_KEY);
      if (setting == null) {
        return false;
      }
      Object value = clusterService.getClusterSettings().get(setting);
      return Boolean.TRUE.equals(value);
    } catch (Exception e) {
      LOG.debug("Failed to evaluate Query Insights PPL recording gate; defaulting to disabled", e);
      return false;
    }
  }

  /**
   * Keeps on {@code task} what its record says about the parsed query: the query as written,
   * literals included, as Query Insights does for a DSL search's source, and whether it is an
   * {@code explain}. Does nothing without a task.
   */
  Consumer<QueryInsightsMetadata> sink(PPLQueryTask task, String queryText) {
    if (task == null) {
      return metadata -> {};
    }
    return metadata -> {
      task.setQueryInsightsQueryText(queryText);
      task.setQueryInsightsExplain(metadata.explain());
    };
  }

  /**
   * Records on the task how the query ended and its latency as the response goes out, for the Query
   * Insights record written later. Returns {@code delegate} unchanged when there is no PPL task.
   */
  ActionListener<TransportPPLQueryResponse> recordCompletion(
      ActionListener<TransportPPLQueryResponse> delegate, PPLQueryTask task) {
    if (task == null) {
      return delegate;
    }
    return new ActionListener<>() {
      @Override
      public void onResponse(TransportPPLQueryResponse response) {
        task.setQueryInsightsLatencyMillis(elapsedMillis(task));
        delegate.onResponse(response);
      }

      @Override
      public void onFailure(Exception e) {
        task.setQueryInsightsLatencyMillis(elapsedMillis(task));
        task.setQueryInsightsFailed(true);
        delegate.onFailure(e);
      }
    };
  }

  /**
   * Runs a query that is recorded. {@code execution} starts the query and answers through the
   * listener it is handed.
   *
   * <p>That listener runs in the caller's context, captured before stamping, so the callback runs
   * without the marker: the worker thread that completes the query carries it, and an in-process
   * caller invoked via NodeClient would otherwise inherit it in onResponse.
   *
   * <p>The marker is stamped inside a stored context, so it is dropped from this thread when this
   * returns, keeping a caller that issues several PPL queries from tagging later ones (or a plain
   * DSL search) with this query's marker. The query's searches still see it: the executor captures
   * the thread context when the work is scheduled, which happens inside {@code execution}.
   */
  void runRecorded(
      PPLQueryTask task,
      ActionListener<TransportPPLQueryResponse> listener,
      Consumer<ActionListener<TransportPPLQueryResponse>> execution) {
    final ThreadContext threadContext = threadPool.getThreadContext();
    ActionListener<TransportPPLQueryResponse> callerListener =
        ContextPreservingActionListener.wrapPreservingContext(listener, threadContext);
    try (ThreadContext.StoredContext ignored = threadContext.newStoredContext(true)) {
      stampParentMarker(task);
      registerReport(task);
      execution.accept(callerListener);
    }
  }

  /**
   * Wraps the runner of a recorded async submission, which {@link #runRecorded} starts like any
   * recorded query. Its query can outlive its task: the submission may answer {@code RUNNING}, and
   * the task unregister, while the job runs on. So from the moment the job starts, the runner holds
   * one of the task's resource-tracking threads, as an open thread scope does. Core tracks a task
   * until no thread holds it, and the report waits for that too (see {@link #registerReport}), so
   * the record covers the CPU and memory of the whole job.
   *
   * <p>When the job ends, it closes its runner, which notes on the task the query's latency, from
   * its submission to then, and whether the job failed or was cancelled, and then lets the task go.
   */
  QueryRunner recordedJob(PPLQueryTask task, QueryRunner runner) {
    return new RecordedJob(task, runner);
  }

  /**
   * The runner of a recorded async job; see {@link #recordedJob}. It lets go of the task once the
   * job ends, as the PPL runner drops its cancel hook: the store keeps a job for polling past its
   * end, and the task keeps the query's partial rows reachable.
   */
  private static final class RecordedJob implements QueryRunner {
    private final QueryRunner delegate;

    /** The query's task until the job starts this runner, or closes it unstarted. */
    private volatile PPLQueryTask task;

    /** The query's task while this runner holds one of its resource-tracking threads. */
    private final AtomicReference<PPLQueryTask> held = new AtomicReference<>();

    private volatile CompletionStage<QueryResult> run;

    RecordedJob(PPLQueryTask task, QueryRunner delegate) {
      this.task = task;
      this.delegate = delegate;
    }

    @Override
    public CompletionStage<QueryResult> run() {
      // On the request thread, before the submission answers, so before the task can unregister.
      PPLQueryTask current = task;
      task = null;
      if (current != null) {
        current.incrementResourceTrackingThreads();
        held.set(current);
      }
      try {
        run = delegate.run();
        return run;
      } catch (RuntimeException e) {
        release(true);
        throw e;
      }
    }

    @Override
    public void cancel() {
      delegate.cancel();
    }

    @Override
    public QueryProgress progress() {
      return delegate.progress();
    }

    @Override
    public Optional<QueryResult.Rows> currentResult() {
      return delegate.currentResult();
    }

    /** Called once the job ended: it succeeded, failed or was cancelled. */
    @Override
    public void close() {
      // A job cancelled before it started closes its runner without running it.
      task = null;
      try {
        delegate.close();
      } finally {
        release(endedExceptionally(run));
      }
    }

    /** Notes how the job ended and lets the task go, once, and only if the job started. */
    private void release(boolean failed) {
      PPLQueryTask current = held.getAndSet(null);
      if (current == null) {
        return;
      }
      try {
        // Up to the job's end. This overwrites the time the submission's response noted, which
        // comes first unless the job ends while a RUNNING response is being sent; then the
        // response's later time stands.
        current.setQueryInsightsLatencyMillis(elapsedMillis(current));
        if (failed) {
          current.setQueryInsightsFailed(true);
        }
      } finally {
        current.decrementResourceTrackingThreads();
      }
    }

    /**
     * Whether the job's run ended in an error, including the cancellation the PPL runner completes
     * it with. The run has ended by the time the job closes its runner.
     */
    private static boolean endedExceptionally(CompletionStage<QueryResult> run) {
      try {
        return run != null && run.toCompletableFuture().isCompletedExceptionally();
      } catch (UnsupportedOperationException e) {
        return false;
      }
    }
  }

  /**
   * Stamp the parent marker so child DSL searches carry it back to this PPL query. The marker is
   * stored on the task only once it is actually in the thread context, and the record later sends
   * whatever was stored: if stamping fails the record goes out with no marker rather than one that
   * no child search carries.
   */
  private void stampParentMarker(PPLQueryTask task) {
    try {
      ThreadContext threadContext = threadPool.getThreadContext();
      String value =
          QueryInsightsMarker.value("PPL", clusterService.localNode().getId(), task.getId());
      // An outer marker is kept rather than replaced: putHeader rejects a duplicate key, and
      // clearing the context first would drop the authenticated-user headers the child searches
      // need. The child searches then belong to that outer query, so this one does not report a
      // record -- see shouldReport.
      if (threadContext.getHeader(QueryInsightsMarker.PARENT_HEADER) == null) {
        threadContext.putHeader(QueryInsightsMarker.PARENT_HEADER, value);
        task.setQueryInsightsParentMarker(value);
      } else {
        task.setQueryInsightsNested(true);
      }
      // Capture the user here; the report listener runs on a thread without the transient.
      task.setQueryInsightsUserInfo(threadContext.getTransient(SECURITY_USER_INFO_TRANSIENT));
    } catch (Exception e) {
      LOG.warn("Failed to stamp Query Insights parent header for query association", e);
    }
  }

  /**
   * Report the finished PPL query once the task is unregistered and every accounting scope has
   * closed, so the measured usage is final.
   */
  private void registerReport(PPLQueryTask task) {
    try {
      boolean registered =
          task.addResourceTrackingCompletionListener(
              new NotifyOnceListener<>() {
                @Override
                protected void innerOnResponse(Task completed) {
                  report((PPLQueryTask) completed);
                }

                @Override
                protected void innerOnFailure(Exception e) {}
              });
      if (registered == false) {
        LOG.debug(
            "Query Insights report listener not registered; resource tracking already complete");
      }
    } catch (Exception e) {
      LOG.warn("Failed to register Query Insights report listener", e);
    }
  }

  /**
   * Whether a finished task should produce a Top N record. Decided from what the metadata sink
   * captured rather than from the route, because the route cannot see either case: {@code explain}
   * is valid inside the query text (not just on {@code /_explain}), and a query that fails to parse
   * never reaches the sink at all, so there is no parsed query to report.
   *
   * <p>A nested query is also skipped: its child searches carry the outer query's marker, so a
   * record built from this task's own id would advertise a marker no child references, and the
   * children's cost would be counted against both records.
   */
  static boolean shouldReport(PPLQueryTask task) {
    return task.getQueryInsightsQueryText() != null
        && !task.isQueryInsightsExplain()
        && !task.isQueryInsightsNested();
  }

  /** Serialize a completed PPL query and send it to Query Insights; errors are ignored. */
  private void report(PPLQueryTask task) {
    if (!shouldReport(task)) {
      return;
    }
    try {
      String nodeId = clusterService.localNode().getId();
      String queryText = task.getQueryInsightsQueryText();

      long cpuNanos = task.getCpuNanos();
      long memoryBytes = task.getAllocatedBytes();

      // Taken when the response was sent (see recordCompletion), or for an async submission when
      // its job ended (see recordedJob), not now: this runs once the last thread scope closes,
      // which a lookahead search still running on the background pool can hold open well past.
      long latencyMillis = task.getQueryInsightsLatencyMillis();
      if (latencyMillis < 0) {
        latencyMillis = elapsedMillis(task);
      }

      // Start time, not report time: Query Insights stamps a search record with the request's
      // start (SearchRequest#getOrCreateAbsoluteStartMillis), so a PPL query is placed in Top N
      // windows the same way, and its record never sorts after the searches it ran.
      long timestampMillis = task.getStartTime();

      // The marker stamped on child DSL tasks, so their cpu/memory rolls up into this parent; null
      // when stamping failed, which the reporter sends as an empty marker.
      String parentMarker = task.getQueryInsightsParentMarker();

      String userInfo = task.getQueryInsightsUserInfo();
      boolean failed = task.isQueryInsightsFailed();

      QueryInsightsReporter.report(
          transportService,
          clusterService.localNode(),
          "PPL",
          parentMarker,
          nodeId,
          queryText,
          timestampMillis,
          latencyMillis,
          cpuNanos,
          memoryBytes,
          userInfo,
          failed);
    } catch (Exception e) {
      LOG.debug("Failed to write PPL query to Query Insights", e);
    }
  }

  /**
   * Wall-clock (monotonic) time since the task started. The profile total is not used: it collapses
   * to ~0 across the thread that finishes the query.
   */
  private static long elapsedMillis(PPLQueryTask task) {
    return Math.max(0L, (System.nanoTime() - task.getStartTimeNanos()) / 1_000_000L);
  }
}
