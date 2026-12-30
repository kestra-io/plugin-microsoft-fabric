package io.kestra.plugin.microsoft.fabric.data.engineering;

import com.fasterxml.jackson.annotation.JsonIgnore;
import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.exceptions.KilledException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.HttpResponse;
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
import java.util.Optional;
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
    private static final Duration MAX_THROTTLED_BACKOFF = Duration.ofMinutes(5);
    static final Duration DEFAULT_POLL_FREQUENCY = Duration.ofSeconds(5);
    static final Duration DEFAULT_TIMEOUT = Duration.ofHours(1);
    static final String STATUS_SUCCEEDED = "Completed";
    static final List<String> TERMINAL_FAILED = List.of("Failed", "Cancelled", "Deduped");

    @Schema(title = "Workspace ID", description = "Microsoft Fabric workspace GUID")
    @jakarta.validation.constraints.NotNull
    @PluginProperty(group = "main")
    protected Property<String> workspaceId;

    @Schema(title = "Poll frequency", description = """
        Interval between status checks while waiting for the job. Must be greater than zero.""")
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Duration> pollFrequency = Property.ofValue(DEFAULT_POLL_FREQUENCY);

    @Schema(title = "Timeout", description = """
        Maximum time to wait for the job. Kestra also uses it as the task timeout, so reaching it stops the task the same way a kill does.""")
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Duration> timeout = Property.ofValue(DEFAULT_TIMEOUT);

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
        // allowFailed hands 4xx responses (401, 429) to the tasks, which check every status code themselves.
        var builder = HttpConfiguration.builder().allowFailed(Property.ofValue(true));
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

    protected static String renderRequired(RunContext runContext, Property<String> property, String name) throws IllegalVariableEvaluationException {
        return runContext.render(property).as(String.class)
            .filter(value -> !value.isBlank())
            .orElseThrow(() -> new IllegalArgumentException("'%s' is required but is missing or rendered empty.".formatted(name)));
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

    private void cancelJobInstance(RunContext runContext, HttpConfiguration httpConfiguration, String jobInstanceUrl, String jobInstanceId, AtomicReference<String> token) {
        var logger = runContext.logger();
        try (var client = HttpClient.builder().runContext(runContext).configuration(httpConfiguration).build()) {
            var response = client.request(HttpRequest.builder()
                .uri(URI.create("%s/cancel".formatted(jobInstanceUrl)))
                .method("POST")
                .addHeader("Authorization", "Bearer %s".formatted(token.get()))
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
        return "%s/workspaces/%s/items/%s/jobs/instances".formatted(fabricApiBase(), workspaceId, itemId);
    }

    protected boolean isCancelled() {
        return isCancelled.get();
    }

    // A kill or a worker shutdown cancels this job instance, including a kill that landed earlier.
    protected void cancelJobOnKill(RunContext runContext, HttpConfiguration httpConfiguration, String jobInstanceUrl, String jobInstanceId, AtomicReference<String> token) {
        killable.set(() -> cancelJobInstance(runContext, httpConfiguration, jobInstanceUrl, jobInstanceId, token));
        if (isCancelled.get()) {
            dispatchRemoteCancel();
        }
    }

    // Polls until Completed or one of TERMINAL_FAILED, and throws on timeout and on kill.
    protected JobInstanceResponse pollUntilTerminal(
        RunContext runContext,
        HttpConfiguration httpConfiguration,
        String jobInstanceUrl,
        String jobInstanceId,
        String jobType,
        AtomicReference<String> token,
        Duration pollFrequency,
        Duration timeout
    ) throws Exception {
        if (pollFrequency.isZero() || pollFrequency.isNegative()) {
            throw new IllegalArgumentException("'pollFrequency' must be greater than zero, got %s.".formatted(pollFrequency));
        }
        var logger = runContext.logger();
        var deadline = Instant.now().plus(timeout);

        while (true) {
            if (isCancelled.get()) {
                throw new KilledException("Stopped polling %s job '%s': the task was killed or the worker is shutting down.".formatted(jobType, jobInstanceId));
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
                throw new TimeoutException("%s job '%s' did not complete within %s. Last status: %s.".formatted(jobType, jobInstanceId, timeout, status));
            }

            awaitCancellable(pollFrequency);
        }
    }

    protected static String failureMessage(String jobType, JobInstanceResponse jobInstance) {
        var reason = jobInstance.failureReasonText();
        return reason != null
            ? "%s job ended with status: %s (%s)".formatted(jobType, jobInstance.getStatus(), reason)
            : "%s job ended with status: %s".formatted(jobType, jobInstance.getStatus());
    }

    private JobInstanceResponse pollStatus(RunContext runContext, HttpConfiguration httpConfiguration, String locationUrl, AtomicReference<String> token) throws Exception {
        var mapper = JacksonMapper.ofJson();
        try (var client = HttpClient.builder().runContext(runContext).configuration(httpConfiguration).build()) {
            while (true) {
                var response = getJobInstance(client, locationUrl, token.get());
                if (response.getStatus().getCode() == 401) {
                    // Tokens expire after 60 to 90 minutes, well within a long wait.
                    runContext.logger().warn("Fabric job status polling received HTTP 401; refreshing the access token and retrying once");
                    token.set(resolveToken(runContext));
                    response = getJobInstance(client, locationUrl, token.get());
                }

                var status = response.getStatus().getCode();
                if (status == 429) {
                    var delay = throttledDelay(response.getHeaders().firstValue("Retry-After"));
                    runContext.logger().debug("Fabric throttled job status polling; retrying in {}", delay);
                    awaitCancellable(delay);
                    if (isCancelled.get()) {
                        throw new KilledException("Stopped polling Fabric job instance: throttled, then the task was killed or the worker is shutting down");
                    }
                    continue;
                }
                if (status == 404) {
                    throw new IllegalStateException("Fabric job instance not found (HTTP 404) at %s. Check workspaceId, itemId and jobInstanceId.".formatted(locationUrl));
                }
                if (status != 200) {
                    throw new IllegalStateException("Status poll failed with HTTP %d: %s".formatted(status, response.getBody()));
                }
                var body = response.getBody();
                if (body == null || body.isBlank()) {
                    throw new IllegalStateException("The Fabric job instance API returned an empty response for %s.".formatted(locationUrl));
                }
                return mapper.readValue(body, JobInstanceResponse.class);
            }
        }
    }

    private static HttpResponse<String> getJobInstance(HttpClient client, String locationUrl, String token) throws Exception {
        return client.request(HttpRequest.builder()
            .uri(URI.create(locationUrl))
            .method("GET")
            .addHeader("Authorization", "Bearer %s".formatted(token))
            .build(), String.class);
    }

    // Retry-After in seconds, between 1 second and 5 minutes. A missing or HTTP-date value waits 30 seconds.
    static Duration throttledDelay(Optional<String> retryAfter) {
        return retryAfter
            .map(String::strip)
            .filter(value -> value.matches("\\d+"))
            .map(value -> value.length() > 6
                ? MAX_THROTTLED_BACKOFF
                : Duration.ofSeconds(Math.clamp(Long.parseLong(value), 1L, MAX_THROTTLED_BACKOFF.toSeconds())))
            .orElse(THROTTLED_BACKOFF);
    }

    record JobResult(String jobInstanceId, String status) {}

    @JsonIgnoreProperties(ignoreUnknown = true)
    @Getter
    @NoArgsConstructor
    static class JobInstanceResponse {
        private String id;
        private String status;
        private FailureReason failureReason;
        private String startTimeUtc;
        private String endTimeUtc;

        String failureReasonText() {
            if (failureReason == null) {
                return null;
            }
            if (failureReason.getMessage() != null) {
                return failureReason.getErrorCode() != null
                    ? "%s: %s".formatted(failureReason.getErrorCode(), failureReason.getMessage())
                    : failureReason.getMessage();
            }
            return failureReason.getErrorCode();
        }
    }

    @JsonIgnoreProperties(ignoreUnknown = true)
    @Getter
    @NoArgsConstructor
    static class FailureReason {
        private String errorCode;
        private String message;
    }
}
