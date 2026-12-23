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
            .willReturn(okJson("{\"id\":\"" + ids.jobInstanceId + "\",\"status\":\"InProgress\"}"))
            .willSetStateTo("done"));
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs("done")
            .willReturn(okJson("""
                {"id":"%s","status":"Completed","startTimeUtc":"2026-12-22T10:00:00Z","endTimeUtc":"2026-12-22T10:05:00Z"}
                """.formatted(ids.jobInstanceId))));

        var output = task(ids, false).run(runContextFactory.of());

        assertThat(output.getJobInstanceId(), is(ids.jobInstanceId));
        assertThat(output.getStatus(), is("Completed"));
        assertThat(output.getStartTimeUtc(), is("2026-12-22T10:00:00Z"));
        assertThat(output.getEndTimeUtc(), is("2026-12-22T10:05:00Z"));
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
            .willReturn(okJson("{\"id\":\"" + ids.jobInstanceId + "\",\"status\":\"Cancelled\"}")));

        var error = assertThrows(RunnableTaskException.class, () -> task(ids, false).run(runContextFactory.of()));

        assertThat(error.getMessage(), containsString("Cancelled"));
        var output = (WaitForJob.Output) error.getOutput();
        assertThat(output.getStatus(), is("Cancelled"));
        assertThat(output.getFailureReason(), nullValue());
    }

    @Test
    void throttledPoll_doesNotFailTheTask() throws Exception {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs(Scenario.STARTED)
            .willReturn(aResponse().withStatus(429).withHeader("Retry-After", "1"))
            .willSetStateTo("done"));
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .inScenario(ids.jobInstanceId).whenScenarioStateIs("done")
            .willReturn(okJson("{\"id\":\"" + ids.jobInstanceId + "\",\"status\":\"Completed\"}")));

        var output = task(ids, false).run(runContextFactory.of());

        assertThat(output.getStatus(), is("Completed"));
        wireMock.verify(2, getRequestedFor(urlEqualTo(ids.pollPath())));
    }

    @Test
    void neverTerminal_timesOut() {
        var ids = new Ids();

        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .willReturn(okJson("{\"id\":\"" + ids.jobInstanceId + "\",\"status\":\"InProgress\"}")));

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
        wireMock.verify(0, postRequestedFor(urlEqualTo(ids.pollPath() + "/cancel")));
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
    void killBeforeRun_neverPolls() {
        var ids = new Ids();
        stubRunningJob(ids);

        var task = task(ids, true);
        task.kill();

        assertThrows(KilledException.class, () -> task.run(runContextFactory.of()));
        wireMock.verify(0, getRequestedFor(urlEqualTo(ids.pollPath())));
    }

    private TestableWaitForJob task(Ids ids, boolean cancelOnKill) {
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
            .fakeToken("test-token")
            .build();
    }

    private static String apiBase() {
        return "http://localhost:" + wireMock.port() + "/v1";
    }

    private static void stubRunningJob(Ids ids) {
        // never terminal, so only a kill can end the poll loop
        wireMock.stubFor(get(urlEqualTo(ids.pollPath()))
            .willReturn(okJson("{\"id\":\"" + ids.jobInstanceId + "\",\"status\":\"InProgress\"}")));
        wireMock.stubFor(post(urlEqualTo(ids.pollPath() + "/cancel"))
            .willReturn(aResponse().withStatus(202)));
    }

    /** Runs the task on its own thread and returns once it has polled at least once, so a kill lands mid-poll. */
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

    /** The cancel request is dispatched off the lifecycle thread, so it can land after run() has already failed. */
    private static void awaitCancelRequest(Ids ids) throws InterruptedException {
        var deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (wireMock.findAll(postRequestedFor(urlEqualTo(ids.pollPath() + "/cancel"))).isEmpty()) {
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
            return "/v1/workspaces/" + workspaceId + "/items/" + itemId + "/jobs/instances";
        }

        String pollPath() {
            return jobsPath() + "/" + jobInstanceId;
        }
    }
}
