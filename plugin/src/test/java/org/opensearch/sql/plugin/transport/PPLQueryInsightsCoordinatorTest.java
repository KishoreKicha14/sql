/*
 * Copyright OpenSearch Contributors
 * SPDX-License-Identifier: Apache-2.0
 */

package org.opensearch.sql.plugin.transport;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Clock;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import org.json.JSONObject;
import org.junit.Test;
import org.opensearch.cluster.service.ClusterService;
import org.opensearch.common.settings.ClusterSettings;
import org.opensearch.common.settings.Setting;
import org.opensearch.common.settings.Settings;
import org.opensearch.core.action.ActionListener;
import org.opensearch.core.action.NotifyOnceListener;
import org.opensearch.core.tasks.TaskId;
import org.opensearch.sql.job.QueryProgress;
import org.opensearch.sql.job.QueryResult;
import org.opensearch.sql.job.QueryRunner;
import org.opensearch.sql.ppl.PPLQueryRunner;
import org.opensearch.sql.ppl.PPLService;
import org.opensearch.sql.ppl.QueryInsightsMetadata;
import org.opensearch.sql.ppl.domain.PPLQueryRequest;
import org.opensearch.tasks.Task;
import org.opensearch.threadpool.ThreadPool;
import org.opensearch.transport.TransportService;

/**
 * What {@link PPLQueryInsightsCoordinator} decides on its own: whether a query is recorded, what
 * its record keeps about the query, how the query ended, which finished queries are reported, and
 * how a recorded async job holds its task until the job ends. {@link
 * TransportPPLQueryActionQueryInsightsTest} drives the record end to end through the action.
 */
public class PPLQueryInsightsCoordinatorTest {

  /** Registered by the Query Insights plugin, so absent when it is not installed. */
  private static final Setting<Boolean> RECORDING =
      Setting.boolSetting(
          PPLQueryInsightsCoordinator.RECORDING_ENABLED_KEY,
          false,
          Setting.Property.NodeScope,
          Setting.Property.Dynamic);

  private final ClusterService clusterService = mock(ClusterService.class);
  private final PPLQueryInsightsCoordinator queryInsights =
      new PPLQueryInsightsCoordinator(
          clusterService, mock(TransportService.class), mock(ThreadPool.class));

  @Test
  public void recordsOnlyAPplTaskWithTheSettingOn() {
    PPLQueryTask task = newTask();

    recording(null);
    assertFalse("Query Insights not installed", queryInsights.isEnabledFor(task));
    recording(false);
    assertFalse(queryInsights.isEnabledFor(task));
    recording(true);
    assertTrue(queryInsights.isEnabledFor(task));
    assertFalse(
        "a task another plugin's copy of the SQL classes created",
        queryInsights.isEnabledFor(null));
  }

  @Test
  public void aFailedSettingsLookupLeavesRecordingOff() {
    when(clusterService.getClusterSettings()).thenThrow(new IllegalStateException("boom"));
    assertFalse(queryInsights.isEnabledFor(newTask()));
  }

  @Test
  public void sinkKeepsTheQueryAsWrittenAndWhetherItIsAnExplain() {
    PPLQueryTask task = newTask();

    queryInsights
        .sink(task, "source=t | where a > 30")
        .accept(new QueryInsightsMetadata("source=t | where a > ***", false));
    assertEquals(
        "the query as written, not anonymized",
        "source=t | where a > 30",
        task.getQueryInsightsQueryText());
    assertFalse(task.isQueryInsightsExplain());

    queryInsights.sink(task, "explain source=t").accept(new QueryInsightsMetadata("x", true));
    assertTrue(task.isQueryInsightsExplain());
  }

  @Test
  public void sinkWithoutATaskDoesNothing() {
    queryInsights.sink(null, "source=t").accept(new QueryInsightsMetadata("source=t", false));
  }

  @Test
  public void completionNotesTheLatencyAndWhetherTheQueryFailed() {
    AtomicReference<Object> outcome = new AtomicReference<>();

    PPLQueryTask answered = newTask();
    TransportPPLQueryResponse response = new TransportPPLQueryResponse("{}");
    queryInsights.recordCompletion(listener(outcome), answered).onResponse(response);
    assertSame(response, outcome.get());
    assertTrue(answered.getQueryInsightsLatencyMillis() >= 0);
    assertFalse(answered.isQueryInsightsFailed());

    PPLQueryTask failed = newTask();
    IllegalStateException boom = new IllegalStateException("boom");
    queryInsights.recordCompletion(listener(outcome), failed).onFailure(boom);
    assertSame(boom, outcome.get());
    assertTrue(failed.getQueryInsightsLatencyMillis() >= 0);
    assertTrue(failed.isQueryInsightsFailed());
  }

  @Test
  public void completionWithoutATaskKeepsTheListener() {
    ActionListener<TransportPPLQueryResponse> listener = listener(new AtomicReference<>());
    assertSame(listener, queryInsights.recordCompletion(listener, null));
  }

  @Test
  public void inlineExplainIsNotReported() {
    // "explain source=t | ..." reaches the execute route because isExplainRequest() only looks at
    // the path, so the sink's flag is what keeps it out of Top N.
    PPLQueryTask task = newTask();
    task.setQueryInsightsQueryText("explain source=table | fields identifier");
    task.setQueryInsightsExplain(true);
    assertFalse(PPLQueryInsightsCoordinator.shouldReport(task));
  }

  @Test
  public void syntaxErrorIsNotReported() {
    // A parse failure throws before the sink runs, leaving no query text to report.
    assertFalse(PPLQueryInsightsCoordinator.shouldReport(newTask()));
  }

  @Test
  public void runtimeFailureAfterPlanningIsReported() {
    // Planning succeeded, so the metadata is present; a later execution failure must still report.
    PPLQueryTask task = newTask();
    task.setQueryInsightsQueryText("source=table | where identifier > 42");
    task.setQueryInsightsFailed(true);
    assertTrue(PPLQueryInsightsCoordinator.shouldReport(task));
  }

  @Test
  public void nestedQueryIsNotReported() {
    // An outer marker was already in the context, so the child searches rolled up into that query.
    // Reporting here would advertise a marker no child references and double count their cost.
    PPLQueryTask task = newTask();
    task.setQueryInsightsQueryText("source=table | where identifier > 42");
    task.setQueryInsightsNested(true);
    assertFalse(PPLQueryInsightsCoordinator.shouldReport(task));
  }

  @Test
  public void nonNestedQueryIsReportedByDefault() {
    // Guards the default: a plain query must not be mistaken for a nested one.
    PPLQueryTask task = newTask();
    task.setQueryInsightsQueryText("source=table | where identifier > 42");
    assertFalse("nested must default to false", task.isQueryInsightsNested());
    assertTrue(PPLQueryInsightsCoordinator.shouldReport(task));
  }

  @Test
  public void aRecordedJobHoldsItsTaskFromItsRunToItsClose() {
    PPLQueryTask task = newTask();
    AtomicInteger trackingDone = trackingDone(task);
    CompletableFuture<QueryResult> run = new CompletableFuture<>();
    QueryRunner job = queryInsights.recordedJob(task, runner(run));

    job.run();
    // The submission answered RUNNING, so its task unregistered; the job runs on.
    task.decrementResourceTrackingThreads();
    assertEquals("tracking ended while the job runs", 0, trackingDone.get());

    run.complete(QueryResult.Rows.EMPTY);
    job.close();
    assertEquals(1, trackingDone.get());
    assertTrue(task.getQueryInsightsLatencyMillis() >= 0);
    assertFalse(task.isQueryInsightsFailed());
  }

  @Test
  public void aRecordedJobLetsItsTaskGoOnlyOnce() {
    PPLQueryTask task = newTask();
    AtomicInteger trackingDone = trackingDone(task);
    CompletableFuture<QueryResult> run = new CompletableFuture<>();
    QueryRunner job = queryInsights.recordedJob(task, runner(run));

    job.run();
    run.complete(QueryResult.Rows.EMPTY);
    job.close();
    job.close();
    assertEquals("a second close let go of the task's own thread", 0, trackingDone.get());

    task.decrementResourceTrackingThreads();
    assertEquals(1, trackingDone.get());
  }

  @Test
  public void aJobClosedBeforeItRanLeavesItsTaskAlone() {
    // A job cancelled while pending closes its runner without running it.
    PPLQueryTask task = newTask();
    AtomicInteger trackingDone = trackingDone(task);
    QueryRunner job = queryInsights.recordedJob(task, runner(new CompletableFuture<>()));

    job.close();
    assertEquals(0, trackingDone.get());
    assertEquals("latency noted", -1L, task.getQueryInsightsLatencyMillis());
    assertFalse(task.isQueryInsightsFailed());

    task.decrementResourceTrackingThreads();
    assertEquals(1, trackingDone.get());
  }

  @Test
  public void aClosedJobNoLongerReachesItsTask() {
    // The store keeps a job for polling past its end, so its runner lets go of the task when the
    // job closes it: a run after that takes no hold.
    PPLQueryTask task = newTask();
    AtomicInteger trackingDone = trackingDone(task);
    QueryRunner job = queryInsights.recordedJob(task, runner(new CompletableFuture<>()));

    job.close();
    job.run();
    task.decrementResourceTrackingThreads();
    assertEquals(1, trackingDone.get());
  }

  @Test
  public void aRunThatThrowsLetsItsTaskGoAsFailed() {
    PPLQueryTask task = newTask();
    AtomicInteger trackingDone = trackingDone(task);
    QueryRunner runner = mock(QueryRunner.class);
    when(runner.run()).thenThrow(new IllegalStateException("boom"));
    QueryRunner job = queryInsights.recordedJob(task, runner);

    assertThrows(IllegalStateException.class, job::run);
    assertTrue(task.isQueryInsightsFailed());
    // The job fails and closes the runner, which has nothing left to let go of.
    job.close();
    assertEquals(0, trackingDone.get());

    task.decrementResourceTrackingThreads();
    assertEquals(1, trackingDone.get());
  }

  @Test
  public void aJobThatFailsIsNotedAsFailed() {
    PPLQueryTask task = newTask();
    CompletableFuture<QueryResult> run = new CompletableFuture<>();
    QueryRunner job = queryInsights.recordedJob(task, runner(run));

    job.run();
    run.completeExceptionally(new IllegalStateException("boom"));
    job.close();
    assertTrue(task.isQueryInsightsFailed());
  }

  @Test
  public void aCancelledJobIsNotedAsFailed() {
    // The PPL runner completes its run exceptionally when cancelled; the record has no field for a
    // cancellation.
    PPLQueryTask task = newTask();
    QueryRunner job =
        queryInsights.recordedJob(
            task,
            new PPLQueryRunner(
                mock(PPLService.class),
                new PPLQueryRequest("source=t", new JSONObject(), "/_plugins/_ppl"),
                PPLService.NO_QUERY_INSIGHTS_SINK,
                Clock.systemUTC(),
                () -> {},
                () -> QueryProgress.NONE,
                Optional::empty));

    job.run();
    job.cancel();
    job.close();
    assertTrue(task.isQueryInsightsFailed());
  }

  @Test
  public void aRecordedJobsLatencyRunsToTheJobsEnd() throws Exception {
    PPLQueryTask task = newTask();
    CompletableFuture<QueryResult> run = new CompletableFuture<>();
    QueryRunner job = queryInsights.recordedJob(task, runner(run));

    job.run();
    task.setQueryInsightsLatencyMillis(0); // what an immediate RUNNING response notes
    Thread.sleep(50);
    run.complete(QueryResult.Rows.EMPTY);
    job.close();
    assertTrue(
        "latency " + task.getQueryInsightsLatencyMillis() + "ms",
        task.getQueryInsightsLatencyMillis() >= 50);
  }

  @Test
  public void aRecordedJobPassesTheJobsCallsToItsRunner() {
    QueryRunner runner = mock(QueryRunner.class);
    QueryProgress progress = new QueryProgress(0.5D);
    Optional<QueryResult.Rows> rows = Optional.of(QueryResult.Rows.EMPTY);
    when(runner.progress()).thenReturn(progress);
    when(runner.currentResult()).thenReturn(rows);
    QueryRunner job = queryInsights.recordedJob(newTask(), runner);

    assertSame(progress, job.progress());
    assertSame(rows, job.currentResult());
    job.cancel();
    verify(runner).cancel();
    job.close();
    verify(runner).close();
  }

  private void recording(Boolean enabled) {
    ClusterSettings settings =
        enabled == null
            ? new ClusterSettings(Settings.EMPTY, Set.of())
            : new ClusterSettings(
                Settings.builder().put(RECORDING.getKey(), enabled).build(),
                Set.<Setting<?>>of(RECORDING));
    when(clusterService.getClusterSettings()).thenReturn(settings);
  }

  private static ActionListener<TransportPPLQueryResponse> listener(
      AtomicReference<Object> outcome) {
    return ActionListener.wrap(outcome::set, outcome::set);
  }

  /** A runner whose run is {@code run}. */
  private static QueryRunner runner(CompletableFuture<QueryResult> run) {
    QueryRunner runner = mock(QueryRunner.class);
    when(runner.run()).thenReturn(run);
    return runner;
  }

  /**
   * Counts the times core's tracking of {@code task} ended: when its last thread is done, as on a
   * node, where the Query Insights report hangs off the same event.
   */
  private static AtomicInteger trackingDone(PPLQueryTask task) {
    AtomicInteger done = new AtomicInteger();
    task.addResourceTrackingCompletionListener(
        new NotifyOnceListener<>() {
          @Override
          protected void innerOnResponse(Task completed) {
            done.incrementAndGet();
          }

          @Override
          protected void innerOnFailure(Exception e) {}
        });
    return done;
  }

  private static PPLQueryTask newTask() {
    return new PPLQueryTask(
        1,
        "transport",
        "cluster:admin/opensearch/ppl",
        "test query",
        TaskId.EMPTY_TASK_ID,
        Map.of());
  }
}
