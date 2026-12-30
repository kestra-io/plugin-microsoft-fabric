package io.kestra.plugin.microsoft.fabric.data.engineering;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.client.WireMock;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import com.github.tomakehurst.wiremock.stubbing.Scenario;
import io.kestra.core.exceptions.KilledException;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContextFactory;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicReference;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class WaitForJobTest {

    @Inject
    private RunContextFactory runContextFactory;

    private static WireMockServer wireMock;

    @BeforeAll
    static void startWireMock() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        wireMock.start();
        WireMock.configureFor(wireMock.port());
    }

    @AfterAll
    static void stopWireMock() {
        wireMock.stop();
    }

    @Test
    void completedJob_returnsStatusAndTimes() throws Exception {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs(Scenario.STARTED)
            .willReturn(okJson(jobJson(ids, "InProgress")))
            .willSetStateTo("done"));
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs("done")
            .willReturn(okJson("""
                {"id":"%s","status":"Completed","startTimeUtc":"2026-12-22T10:00:00Z","endTimeUtc":"2026-12-22T10:05:00Z"}
                """.formatted(ids.jobInstanceId))));

        var output = task(ids, false).run(runContextFactory.of());

        assertThat(output.getJobInstanceId(), is(ids.jobInstanceId));
        assertThat(output.getStatus(), is("Completed"));
        assertThat(output.getStartTimeUtc(), is(Instant.parse("2026-12-22T10:00:00Z")));
        assertThat(output.getEndTimeUtc(), is(Instant.parse("2026-12-22T10:05:00Z")));
        assertThat(output.getFailureReason(), nullValue());
        wireMock.verify(2, getRequestedFor(urlEqualTo(ids.pollPath()))
            .withHeader("Authorization", equalTo("Bearer test-token")));
        // it never submits a job
        wireMock.verify(0, postRequestedFor(urlPathEqualTo(ids.jobsPath())));
    }

    @Test
    void failedJob_throwsWithTheFailureReason() {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .willReturn(okJson("""
                {"id":"%s","status":"Failed","failureReason":{"errorCode":"NotebookExecutionFailed","message":"Cell 3 raised an error"}}
                """.formatted(ids.jobInstanceId))));

        var error = assertThrows(RunnableTaskException.class, () -> task(ids, false).run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("Failed"));
        assertThat(error.getMessage(), containsString("NotebookExecutionFailed: Cell 3 raised an error"));
        var output = (WaitForJob.Output) error.getOutput();
        assertThat(output.getStatus(), is("Failed"));
        assertThat(output.getFailureReason(), is("NotebookExecutionFailed: Cell 3 raised an error"));
        assertThat(output.getJobInstanceId(), is(ids.jobInstanceId));
    }

    @Test
    void cancelledJob_throws() {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .willReturn(okJson(jobJson(ids, "Cancelled"))));

        var error = assertThrows(RunnableTaskException.class, () -> task(ids, false).run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("Cancelled"));
        var output = (WaitForJob.Output) error.getOutput();
        assertThat(output.getStatus(), is("Cancelled"));
        assertThat(output.getFailureReason(), nullValue());
    }

    @Test
    void twoThrottledPollsInARow_doNotFailTheTask() throws Exception {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs(Scenario.STARTED)
            .willReturn(aResponse().withStatus(429).withHeader("Retry-After", "1"))
            .willSetStateTo("throttled again"));
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs("throttled again")
            .willReturn(aResponse().withStatus(429).withHeader("Retry-After", "1"))
            .willSetStateTo("done"));
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs("done")
            .willReturn(okJson(jobJson(ids, "Completed"))));

        var output = task(ids, false).run(runContextFactory.of());

        assertThat(output.getStatus(), is("Completed"));
        wireMock.verify(3, getRequestedFor(urlEqualTo(ids.pollPath())));
    }

    @Test
    void expiredToken_isRefreshedOnce() throws Exception {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .withHeader("Authorization", equalTo("Bearer test-token"))
            .willReturn(aResponse().withStatus(401)));
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .withHeader("Authorization", equalTo("Bearer fresh-token"))
            .willReturn(okJson(jobJson(ids, "Completed"))));

        var task = taskBuilder(ids, false).refreshedToken("fresh-token").build();
        var output = task.run(runContextFactory.of());

        assertThat(output.getStatus(), is("Completed"));
        wireMock.verify(1, getRequestedFor(urlEqualTo(ids.pollPath())).withHeader("Authorization", equalTo("Bearer test-token")));
        wireMock.verify(1, getRequestedFor(urlEqualTo(ids.pollPath())).withHeader("Authorization", equalTo("Bearer fresh-token")));
    }

    @Test
    void stillUnauthorizedAfterTheRefresh_failsWithTheStatus() {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .willReturn(aResponse().withStatus(401).withBody("token rejected")));

        var task = taskBuilder(ids, false).refreshedToken("fresh-token").build();
        var error = assertThrows(IllegalStateException.class, () -> task.run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("HTTP 401"));
        wireMock.verify(2, getRequestedFor(urlEqualTo(ids.pollPath())));
    }

    @Test
    void emptyJobInstanceId_namesTheProperty() {
        var ids = new Ids();

        var task = taskBuilder(ids, false).jobInstanceId(Property.ofValue("")).build();
        var error = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("jobInstanceId"));
        wireMock.verify(0, getRequestedFor(urlPathMatching("%s.*".formatted(ids.jobsPath()))));
    }

    @Test
    void neverTerminal_timesOut() {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .willReturn(okJson(jobJson(ids, "InProgress"))));

        var task = TestableWaitForJob.builder()
            .id(UUID.randomUUID().toString())
            .type(WaitForJob.class.getName())
            .workspaceId(Property.ofValue(ids.workspaceId))
            .itemId(Property.ofValue(ids.itemId))
            .jobInstanceId(Property.ofValue(ids.jobInstanceId))
            .pollFrequency(Property.ofValue(Duration.ofMillis(100)))
            .timeout(Property.ofValue(Duration.ofMillis(500)))
            .fabricApiBaseOverride(apiBase())
            .fakeToken("test-token")
            .build();

        assertThrows(TimeoutException.class, () -> task.run(runContextFactory.of()));
    }

    @Test
    void kill_stopsPollingWithoutCancellingTheJobByDefault() throws Exception {
        var ids = new Ids();
        stubRunningJob(ids);

        var task = task(ids, false);
        var failure = runUntilPolling(task, ids);

        task.kill();

        assertThat(failure.done().await(10, TimeUnit.SECONDS), is(true));
        assertThat(failure.error().get(), instanceOf(KilledException.class));
        // give a background cancel, if any, the time to land
        Thread.sleep(500);
        wireMock.verify(0, postRequestedFor(urlEqualTo(ids.cancelPath())));
    }

    @Test
    void kill_cancelsTheJobWhenCancelOnKillIsTrue() throws Exception {
        var ids = new Ids();
        stubRunningJob(ids);

        var task = task(ids, true);
        var failure = runUntilPolling(task, ids);

        task.kill();

        assertThat(failure.done().await(10, TimeUnit.SECONDS), is(true));
        assertThat(failure.error().get(), instanceOf(KilledException.class));
        awaitCancelRequest(ids);
    }

    @Test
    void unknownJobInstance_namesTheIdsToCheck() {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath())).willReturn(aResponse().withStatus(404)));

        var error = assertThrows(IllegalStateException.class, () -> task(ids, false).run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("HTTP 404"));
        assertThat(error.getMessage(), containsString("Check workspaceId, itemId and jobInstanceId"));
    }

    @Test
    void emptyStatusBody_failsWithAClearMessage() {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath())).willReturn(aResponse().withStatus(200)));

        var error = assertThrows(IllegalStateException.class, () -> task(ids, false).run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("empty response"));
    }

    @Test
    void fabricTimesWithoutAnOffset_areReadAsUtc() {
        assertThat(WaitForJob.parseUtc("2023-08-22T06:35:00.7812154"), is(Instant.parse("2023-08-22T06:35:00.7812154Z")));
        assertThat(WaitForJob.parseUtc("2023-08-22T06:35:00Z"), is(Instant.parse("2023-08-22T06:35:00Z")));
        assertThat(WaitForJob.parseUtc(null), nullValue());
    }

    @Test
    void zeroPollFrequency_isRejectedBeforePolling() {
        var ids = new Ids();

        var task = taskBuilder(ids, false).pollFrequency(Property.ofValue(Duration.ZERO)).build();
        var error = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("pollFrequency"));
        wireMock.verify(0, getRequestedFor(urlEqualTo(ids.pollPath())));
    }

    @Test
    void retryAfter_isBoundedAndDefaultsToThirtySeconds() {
        assertThat(AbstractEngineering.throttledDelay(Optional.of("7")), is(Duration.ofSeconds(7)));
        assertThat(AbstractEngineering.throttledDelay(Optional.of("0")), is(Duration.ofSeconds(1)));
        assertThat(AbstractEngineering.throttledDelay(Optional.of("600")), is(Duration.ofMinutes(5)));
        assertThat(AbstractEngineering.throttledDelay(Optional.of("99999999999999999999")), is(Duration.ofMinutes(5)));
        assertThat(AbstractEngineering.throttledDelay(Optional.of("Wed, 21 Oct 2026 07:28:00 GMT")), is(Duration.ofSeconds(30)));
        assertThat(AbstractEngineering.throttledDelay(Optional.empty()), is(Duration.ofSeconds(30)));
    }

    @Test
    void killBeforeRun_neverPolls() {
        var ids = new Ids();
        stubRunningJob(ids);

        var task = task(ids, true);
        task.kill();

        assertThrows(KilledException.class, () -> task.run(runContextFactory.of()));
        wireMock.verify(0, getRequestedFor(urlEqualTo(ids.pollPath())));
    }

    private TestableWaitForJob task(Ids ids, boolean cancelOnKill) {
        return taskBuilder(ids, cancelOnKill).build();
    }

    private TestableWaitForJob.TestableWaitForJobBuilder<?, ?> taskBuilder(Ids ids, boolean cancelOnKill) {
        return TestableWaitForJob.builder()
            .id(UUID.randomUUID().toString())
            .type(WaitForJob.class.getName())
            .workspaceId(Property.ofValue(ids.workspaceId))
            .itemId(Property.ofValue(ids.itemId))
            .jobInstanceId(Property.ofValue(ids.jobInstanceId))
            .cancelOnKill(Property.ofValue(cancelOnKill))
            .pollFrequency(Property.ofValue(Duration.ofMillis(100)))
            .timeout(Property.ofValue(Duration.ofSeconds(30)))
            .fabricApiBaseOverride(apiBase())
            .fakeToken("test-token");
    }

    private static String jobJson(Ids ids, String status) {
        return """
            {"id":"%s","status":"%s"}""".formatted(ids.jobInstanceId, status);
    }

    private static String apiBase() {
        return "http://localhost:%d/v1".formatted(wireMock.port());
    }

    private static void stubRunningJob(Ids ids) {
        // never terminal, so only a kill can end the poll loop
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .willReturn(okJson(jobJson(ids, "InProgress"))));
        wireMock.stubFor(post(urlEqualTo(ids.cancelPath()))
            .willReturn(aResponse().withStatus(202)));
    }

    // Runs the task on its own thread and returns once it has polled, so a kill lands mid-poll.
    private TaskFailure runUntilPolling(TestableWaitForJob task, Ids ids) throws Exception {
        var runContext = runContextFactory.of();
        var done = new CountDownLatch(1);
        var error = new AtomicReference<Throwable>();

        var thread = new Thread(() -> {
            try {
                task.run(runContext);
            } catch (Throwable t) {
                error.set(t);
            } finally {
                done.countDown();
            }
        });
        thread.setDaemon(true);
        thread.start();

        awaitPolls(ids, 1);
        return new TaskFailure(done, error);
    }

    private static void awaitPolls(Ids ids, int count) throws InterruptedException {
        var deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (wireMock.findAll(getRequestedFor(urlEqualTo(ids.pollPath()))).size() < count) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("task never polled the job instance");
            }
            Thread.sleep(25);
        }
    }

    // The cancel request is dispatched off the lifecycle thread, so it can land after run() has failed.
    private static void awaitCancelRequest(Ids ids) throws InterruptedException {
        var deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (wireMock.findAll(postRequestedFor(urlEqualTo(ids.cancelPath()))).isEmpty()) {
            if (System.nanoTime() > deadline) {
                throw new AssertionError("no cancel request reached the Fabric API");
            }
            Thread.sleep(25);
        }
    }

    private record TaskFailure(CountDownLatch done, AtomicReference<Throwable> error) {}

    private static final class Ids {
        final String workspaceId = UUID.randomUUID().toString();
        final String itemId = UUID.randomUUID().toString();
        final String jobInstanceId = UUID.randomUUID().toString();

        String jobsPath() {
            return "/v1/workspaces/%s/items/%s/jobs/instances".formatted(workspaceId, itemId);
        }

        String pollPath() {
            return "%s/%s".formatted(jobsPath(), jobInstanceId);
        }

        String cancelPath() {
            return "%s/cancel".formatted(pollPath());
        }
    }
}
