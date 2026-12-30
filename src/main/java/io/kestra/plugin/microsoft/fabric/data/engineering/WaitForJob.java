package io.kestra.plugin.microsoft.fabric.data.engineering;

import io.kestra.core.exceptions.KilledException;
import io.kestra.core.models.annotations.Example;
import io.kestra.core.models.annotations.Plugin;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.RunnableTask;
import io.kestra.core.models.tasks.RunnableTaskException;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import jakarta.validation.constraints.NotNull;
import lombok.*;
import lombok.experimental.SuperBuilder;

import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeParseException;
import java.util.concurrent.atomic.AtomicReference;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
@Plugin(
    examples = {
        @Example(
            full = true,
            title = "Submit a notebook without waiting, then wait for its job instance in a separate task.",
            code = """
                id: fabric_wait_for_job
                namespace: company.team

                tasks:
                  - id: run_notebook
                    type: io.kestra.plugin.microsoft.fabric.data.engineering.RunNotebook
                    tenantId: "{{ secret('FABRIC_TENANT_ID') }}"
                    clientId: "{{ secret('FABRIC_CLIENT_ID') }}"
                    clientSecret: "{{ secret('FABRIC_CLIENT_SECRET') }}"
                    workspaceId: "your-workspace-id"
                    notebookId: "your-notebook-item-id"
                    wait: false

                  - id: wait_for_notebook
                    type: io.kestra.plugin.microsoft.fabric.data.engineering.WaitForJob
                    tenantId: "{{ secret('FABRIC_TENANT_ID') }}"
                    clientId: "{{ secret('FABRIC_CLIENT_ID') }}"
                    clientSecret: "{{ secret('FABRIC_CLIENT_SECRET') }}"
                    workspaceId: "your-workspace-id"
                    itemId: "your-notebook-item-id"
                    jobInstanceId: "{{ outputs.run_notebook.jobInstanceId }}"
                    pollFrequency: PT30S
                    timeout: PT10H
                """
        )
    }
)
@Schema(
    title = "Wait for an existing Microsoft Fabric job instance",
    description = """
        Polls a job instance that already exists, for example one started by `RunNotebook`, `RunPipeline` or `RunSparkJob` \
        with `wait: false`, until it reaches a terminal state. Succeeds on `Completed`, fails on `Failed`, `Cancelled` or \
        `Deduped`. It backs off when the API answers HTTP 429, and refreshes the access token once when a poll gets HTTP 401.
        The task never submits a job, so it is safe to retry or restart. By default a kill or a worker shutdown only stops \
        the polling and leaves the Fabric job running; set `cancelOnKill: true` to cancel the job as well.
        Defaults: pollFrequency=PT5S, timeout=PT1H.
        """
)
public class WaitForJob extends AbstractEngineering implements RunnableTask<WaitForJob.Output> {

    @Schema(
        title = "Item ID",
        description = """
            Microsoft Fabric item GUID (notebook, pipeline or Spark job definition) that the job instance belongs to.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> itemId;

    @Schema(
        title = "Job instance ID",
        description = """
            ID of the existing job instance to wait for, for example `{{ outputs.run_notebook.jobInstanceId }}`.
            """
    )
    @NotNull
    @PluginProperty(group = "main")
    private Property<String> jobInstanceId;

    @Schema(
        title = "Cancel the job on kill",
        description = """
            When true, killing the task, shutting down the worker or reaching `timeout` also cancels the Fabric job instance.
            Defaults to false, because the job is usually owned by another task.
            """
    )
    @Builder.Default
    @PluginProperty(group = "execution")
    private Property<Boolean> cancelOnKill = Property.ofValue(Boolean.FALSE);

    @Override
    public Output run(RunContext runContext) throws Exception {
        var rWorkspaceId = renderRequired(runContext, workspaceId, "workspaceId");
        var rItemId = renderRequired(runContext, itemId, "itemId");
        var rJobInstanceId = renderRequired(runContext, jobInstanceId, "jobInstanceId");
        var rPollFrequency = runContext.render(pollFrequency).as(Duration.class).orElse(DEFAULT_POLL_FREQUENCY);
        var rTimeout = runContext.render(timeout).as(Duration.class).orElse(DEFAULT_TIMEOUT);
        var rCancelOnKill = runContext.render(cancelOnKill).as(Boolean.class).orElse(Boolean.FALSE);

        if (isCancelled()) {
            throw new KilledException("Task was killed before waiting for job instance '%s'.".formatted(rJobInstanceId));
        }

        var httpConfiguration = httpConfiguration(runContext);
        var token = new AtomicReference<>(resolveToken(runContext));
        var jobInstanceUrl = "%s/%s".formatted(jobInstancesUrl(rWorkspaceId, rItemId), rJobInstanceId);

        runContext.logger().info("Waiting for Fabric job instance '{}' of item '{}' in workspace '{}'", rJobInstanceId, rItemId, rWorkspaceId);

        if (Boolean.TRUE.equals(rCancelOnKill)) {
            cancelJobOnKill(runContext, httpConfiguration, jobInstanceUrl, rJobInstanceId, token);
        }

        var jobInstance = pollUntilTerminal(runContext, httpConfiguration, jobInstanceUrl, rJobInstanceId, "Fabric", token, rPollFrequency, rTimeout);

        var output = Output.builder()
            .jobInstanceId(rJobInstanceId)
            .status(jobInstance.getStatus())
            .failureReason(jobInstance.failureReasonText())
            .startTimeUtc(parseUtc(jobInstance.getStartTimeUtc()))
            .endTimeUtc(parseUtc(jobInstance.getEndTimeUtc()))
            .build();

        if (TERMINAL_FAILED.contains(jobInstance.getStatus())) {
            // The outputs stay on the failed task run, so an errors branch can read failureReason.
            throw new RunnableTaskException(failureMessage("Fabric", jobInstance), output);
        }
        return output;
    }

    // Fabric returns UTC times without an offset, such as 2023-08-22T06:35:00.7812154.
    static Instant parseUtc(String value) {
        if (value == null || value.isBlank()) {
            return null;
        }
        try {
            return Instant.parse(value);
        } catch (DateTimeParseException e) {
            return LocalDateTime.parse(value).toInstant(ZoneOffset.UTC);
        }
    }

    @Builder
    @Getter
    public static class Output implements io.kestra.core.models.tasks.Output {
        @Schema(title = "Job instance ID", description = """
            ID of the job instance that was awaited.""")
        private final String jobInstanceId;

        @Schema(title = "Final status", description = """
            Terminal status of the job instance.""")
        private final String status;

        @Schema(
            title = "Failure reason",
            description = """
                Error code and message that Fabric returned for a `Failed`, `Cancelled` or `Deduped` job; null when the job completed.
                The task fails in those states, and this output stays on the failed task run.
                """
        )
        private final String failureReason;

        @Schema(title = "Start time (UTC)", description = """
            Start time of the job instance, in UTC.""")
        private final Instant startTimeUtc;

        @Schema(title = "End time (UTC)", description = """
            End time of the job instance, in UTC.""")
        private final Instant endTimeUtc;
    }
}
