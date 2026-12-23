package io.kestra.plugin.microsoft.fabric.data.engineering;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.kestra.core.exceptions.KilledException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.http.client.configurations.HttpConfiguration;
import io.kestra.core.models.WorkerJobLifecycle;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.kestra.core.serializers.JacksonMapper;
import io.kestra.plugin.microsoft.fabric.AbstractFabricConnection;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

import java.net.Proxy;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
abstract class AbstractEngineering extends AbstractFabricConnection implements WorkerJobLifecycle {

    private static final Logger LOG = LoggerFactory.getLogger(AbstractEngineering.class);

    private static final String FABRIC_API_BASE = "https://api.fabric.microsoft.com/v1";
    private static final Duration THROTTLED_BACKOFF = Duration.ofSeconds(30);
    static final String STATUS_SUCCEEDED = "Completed";
    static final List<String> TERMINAL_FAILED = List.of("Failed", "Cancelled", "Deduped");

    @Schema(title = "Workspace ID", description = "Microsoft Fabric workspace GUID")
    @jakarta.validation.constraints.NotNull
    @PluginProperty(group = "main")
    protected Property<String> workspaceId;

    @Schema(title = "Poll frequency", description = "Interval between status checks while waiting for the job")
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Duration> pollFrequency = Property.ofValue(Duration.ofSeconds(5));

    @Schema(title = "Timeout", description = "Maximum time to wait for completion; throws TimeoutException when exceeded")
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Duration> timeout = Property.ofValue(Duration.ofHours(1));

    // Never reset at the start of run(): each retry attempt deserializes a fresh task instance, so a
    // reset would only ever swallow a kill delivered just before run() on this same instance.
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicBoolean isCancelled = new AtomicBoolean(false);

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicBoolean cancelDispatched = new AtomicBoolean(false);

    /** Set once the job instance is known, so a kill cancels the live job rather than a stale one. */
    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final AtomicReference<Runnable> killable = new AtomicReference<>();

    @JsonIgnore
    @Getter(AccessLevel.NONE)
    @EqualsAndHashCode.Exclude
    @ToString.Exclude
    @Builder.Default
    private final CountDownLatch cancelSignal = new CountDownLatch(1);

    protected String fabricApiBase() {
        return FABRIC_API_BASE;
    }

    protected HttpConfiguration httpConfiguration(RunContext runContext) throws Exception {
        var builder = HttpConfiguration.builder();
        var rProxy = renderProxy(runContext);
        if (rProxy.isPresent()) {
            if (rProxy.get().type() == Proxy.Type.SOCKS) {
                throw new IllegalArgumentException("Data Engineering tasks only support an HTTP proxy (proxy.type: HTTP)");
            }
            builder.proxy(proxy);
        }
        return builder.build();
    }

    protected String resolveToken(RunContext runContext) throws Exception {
        return bearerToken(runContext);
    }

    @Override
    public void kill() {
        this.cancel();
    }

    // A graceful shutdown ends the task terminally inside the grace period, never resubmitted, so leaving the
    // Fabric job running would orphan it for good.
    @Override
    public void stop() {
        this.cancel();
    }

    private void cancel() {
        if (!isCancelled.compareAndSet(false, true)) {
            return;
        }

        // Wakes the poll loop now instead of leaving it asleep for up to pollFrequency.
        cancelSignal.countDown();
        dispatchRemoteCancel();
    }

    /**
     * Sends the cancel request on a background thread: kill() and stop() run on the worker lifecycle thread and
     * must not block. Delivery is best-effort, an abrupt worker exit can cut the request off before it lands.
     */
    private void dispatchRemoteCancel() {
        var remoteCancel = killable.get();

        // Nothing to cancel yet: leave cancelDispatched unset, or the dispatch from cancelJobOnKill() once the
        // job instance is known would be silently skipped.
        if (remoteCancel == null || !cancelDispatched.compareAndSet(false, true)) {
            return;
        }

        try {
            Thread.ofVirtual().name("fabric-job-instance-cancel").start(remoteCancel);
        } catch (Exception e) {
            // kill() and stop() must never throw. The cancel outcome itself is logged on the execution by
            // cancelJobInstance; this only reports that the dispatch never started.
            LOG.warn("Failed to dispatch the Fabric job instance cancellation", e);
        }
    }

    private void cancelJobInstance(RunContext runContext, HttpConfiguration httpConfiguration, String jobInstanceUrl, String jobInstanceId, String token) {
        var logger = runContext.logger();
        try (var client = HttpClient.builder().runContext(runContext).configuration(httpConfiguration).build()) {
            var response = client.request(HttpRequest.builder()
                .uri(URI.create(jobInstanceUrl + "/cancel"))
                .method("POST")
                .addHeader("Authorization", "Bearer " + token)
                .build(), String.class);

            int status = response.getStatus().getCode();
            if (status == 200 || status == 202) {
                logger.info("Requested cancellation of Fabric job instance '{}'", jobInstanceId);
            } else {
                logger.warn("Cancellation of Fabric job instance '{}' returned HTTP {}: {}", jobInstanceId, status, response.getBody());
            }
        } catch (Exception e) {
            logger.warn("Failed to cancel Fabric job instance '{}', it may still be running", jobInstanceId, e);
        }
    }

    /** Sleeps for {@code duration}, waking early when a kill or stop lands. */
    private void awaitCancellable(Duration duration) throws InterruptedException {
        try {
            cancelSignal.await(duration.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw e;
        }
    }

    protected String jobInstancesUrl(String workspaceId, String itemId) {
        return fabricApiBase() + "/workspaces/" + workspaceId + "/items/" + itemId + "/jobs/instances";
    }

    protected boolean isCancelled() {
        return isCancelled.get();
    }

    /**
     * Makes a kill or a worker shutdown cancel this job instance in Fabric. A kill that landed before this call found
     * nothing to cancel, so it is dispatched here.
     */
    protected void cancelJobOnKill(RunContext runContext, HttpConfiguration httpConfiguration, String jobInstanceUrl, String jobInstanceId, String token) {
        killable.set(() -> cancelJobInstance(runContext, httpConfiguration, jobInstanceUrl, jobInstanceId, token));
        if (isCancelled.get()) {
            dispatchRemoteCancel();
        }
    }

    /**
     * Polls a job instance until it reaches a terminal state and returns it: {@code Completed}, or one of
     * {@link #TERMINAL_FAILED}, which the caller reports with {@link #failureMessage}. Throws on timeout and when the
     * task is killed.
     */
    protected JobInstanceResponse pollUntilTerminal(
        RunContext runContext,
        HttpConfiguration httpConfiguration,
        String jobInstanceUrl,
        String jobInstanceId,
        String jobType,
        String token,
        Duration pollFrequency,
        Duration timeout
    ) throws Exception {
        var logger = runContext.logger();
        var deadline = Instant.now().plus(timeout);

        while (true) {
            if (isCancelled.get()) {
                throw new KilledException("Stopped polling " + jobType + " job '" + jobInstanceId
                    + "': the task was killed or the worker is shutting down");
            }

            var jobInstance = pollStatus(runContext, httpConfiguration, jobInstanceUrl, token);
            var status = jobInstance.getStatus();
            logger.debug("{} job '{}' status: {}", jobType, jobInstanceId, status);

            if (STATUS_SUCCEEDED.equals(status)) {
                logger.info("{} job '{}' completed with status '{}'", jobType, jobInstanceId, status);
                return jobInstance;
            }
            if (TERMINAL_FAILED.contains(status)) {
                return jobInstance;
            }
            if (Instant.now().isAfter(deadline)) {
                throw new TimeoutException(jobType + " job '" + jobInstanceId + "' did not complete within " + timeout + "; last status: " + status);
            }

            awaitCancellable(pollFrequency);
        }
    }

    protected static String failureMessage(String jobType, JobInstanceResponse jobInstance) {
        var reason = jobInstance.failureMessage();
        return jobType + " job ended with status: " + jobInstance.getStatus() + (reason != null ? " (" + reason + ")" : "");
    }

    private JobInstanceResponse pollStatus(RunContext runContext, HttpConfiguration httpConfiguration, String locationUrl, String token) throws Exception {
        var mapper = JacksonMapper.ofJson();
        try (var client = HttpClient.builder().runContext(runContext).configuration(httpConfiguration).build()) {
            while (true) {
                var request = HttpRequest.builder()
                    .uri(URI.create(locationUrl))
                    .method("GET")
                    .addHeader("Authorization", "Bearer " + token)
                    .build();

                var response = client.request(request, String.class);
                if (response.getStatus().getCode() == 429) {
                    awaitCancellable(THROTTLED_BACKOFF);
                    if (isCancelled.get()) {
                        throw new KilledException("Stopped polling Fabric job instance: throttled, then the task was killed or the worker is shutting down");
                    }
                    continue;
                }
                if (response.getStatus().getCode() != 200) {
                    throw new RuntimeException("Status poll failed with HTTP " + response.getStatus().getCode());
                }
                return mapper.readValue(response.getBody(), JobInstanceResponse.class);
            }
        }
    }

    record JobResult(String jobInstanceId, String status) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    @Getter
    @NoArgsConstructor
    @AllArgsConstructor
    static class JobInstanceResponse {
        private String id;
        private String status;
        private FailureReason failureReason;
        private String startTimeUtc;
        private String endTimeUtc;

        JobInstanceResponse(String id, String status) {
            this(id, status, null, null, null);
        }

        String failureMessage() {
            if (failureReason == null) {
                return null;
            }
            if (failureReason.getMessage() != null) {
                return failureReason.getErrorCode() != null
                    ? failureReason.getErrorCode() + ": " + failureReason.getMessage()
                    : failureReason.getMessage();
            }
            return failureReason.getErrorCode();
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @Getter
    @NoArgsConstructor
    @AllArgsConstructor
    static class FailureReason {
        private String errorCode;
        private String message;
    }
}
