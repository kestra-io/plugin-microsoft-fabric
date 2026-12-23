package io.kestra.plugin.microsoft.fabric.data.engineering;

import io.kestra.core.exceptions.KilledException;
import io.kestra.core.http.HttpRequest;
import io.kestra.core.http.client.HttpClient;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.*;
import lombok.experimental.SuperBuilder;

import java.net.URI;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;

/**
 * Base class of the tasks that submit a Fabric job: they can pass parameters and choose whether to wait for it.
 */
@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
abstract class AbstractRunJob extends AbstractEngineering {

    @Schema(title = "Execution parameters", description = "Key/value parameters passed to the job execution")
    @Builder.Default
    @PluginProperty(group = "main")
    protected Property<Map<String, Object>> parameters = Property.ofValue(new HashMap<>());

    @Schema(title = "Wait for completion", description = "Poll until the job reaches a terminal state; returns the job instance ID immediately when false")
    @Builder.Default
    @PluginProperty(group = "execution")
    protected Property<Boolean> wait = Property.ofValue(Boolean.TRUE);

    protected JobResult submitAndWait(RunContext runContext, String itemId, String jobType) throws Exception {
        var logger = runContext.logger();

        var rWorkspaceId = runContext.render(workspaceId).as(String.class).orElseThrow();
        var rParameters = runContext.render(parameters).asMap(String.class, Object.class);
        var rWait = runContext.render(wait).as(Boolean.class).orElse(Boolean.TRUE);
        var rPollFrequency = runContext.render(pollFrequency).as(Duration.class).orElse(Duration.ofSeconds(5));
        var rTimeout = runContext.render(timeout).as(Duration.class).orElse(Duration.ofHours(1));

        if (isCancelled()) {
            throw new KilledException("Task was killed before the " + jobType + " job was submitted");
        }

        var httpConfiguration = httpConfiguration(runContext);

        var token = resolveToken(runContext);
        var startUrl = URI.create(jobInstancesUrl(rWorkspaceId, itemId) + "?jobType=" + jobType);

        var body = Map.of("executionData", Map.of("parameters", rParameters));

        String locationHeader;
        try (var client = HttpClient.builder().runContext(runContext).configuration(httpConfiguration).build()) {
            var request = HttpRequest.builder()
                .uri(startUrl)
                .method("POST")
                .addHeader("Authorization", "Bearer " + token)
                .body(HttpRequest.JsonRequestBody.builder().content(body).build())
                .build();

            var response = client.request(request, String.class);
            int status = response.getStatus().getCode();
            if (status != 202) {
                throw new RuntimeException("Job submit failed with HTTP " + status + ": " + response.getBody());
            }

            locationHeader = response.getHeaders().firstValue("Location").orElse(null);
            if (locationHeader == null) {
                throw new IllegalStateException("202 response missing Location header");
            }
            logger.info("Submitted {} job for item '{}' in workspace '{}', polling {}", jobType, itemId, rWorkspaceId, locationHeader);
        }

        var jobInstanceId = locationHeader.substring(locationHeader.lastIndexOf('/') + 1);

        // fire-and-forget: the job is meant to outlive the task run, so a kill must not cancel it
        if (!Boolean.TRUE.equals(rWait)) {
            return new JobResult(jobInstanceId, "Running");
        }

        cancelJobOnKill(runContext, httpConfiguration, locationHeader, jobInstanceId, token);
        if (isCancelled()) {
            throw new KilledException(jobType + " job '" + jobInstanceId + "' was killed before completion");
        }

        var jobInstance = pollUntilTerminal(runContext, httpConfiguration, locationHeader, jobInstanceId, jobType, token, rPollFrequency, rTimeout);
        if (TERMINAL_FAILED.contains(jobInstance.getStatus())) {
            throw new RuntimeException(failureMessage(jobType, jobInstance));
        }
        return new JobResult(jobInstanceId, jobInstance.getStatus());
    }
}
