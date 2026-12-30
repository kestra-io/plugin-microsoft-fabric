# How to use the Microsoft Fabric plugin

Interact with Microsoft Fabric — OneLake storage, Warehouse SQL, notebooks, Spark jobs, pipelines, and Power BI dataset refreshes — from Kestra flows.

## Authentication

Most Fabric tasks use `tenantId`, `clientId`, and `clientSecret` for service principal authentication. When all three are provided, the plugin uses `ClientSecretCredential`; otherwise it falls back to `DefaultAzureCredential`. Store secrets in [secrets](https://kestra.io/docs/concepts/secret).

Power BI dataset refresh uses the Power BI REST API's authentication resource/scope (`https://analysis.windows.net/powerbi/api`) and retains the legacy `tenantId`, `clientId`, and `clientSecret` fields, rather than reusing the Microsoft Fabric REST API token scope.

### Proxy

OneLake, Data Engineering and Warehouse tasks accept a `proxy` property (`type`, `address`, `port`, `username`, `password`) for token requests, OneLake and the Fabric REST API. `type` must be `HTTP` or `SOCKS` once `address` is set (`SOCKS` is not supported by Data Engineering tasks). The managed identity endpoint and loopback addresses bypass the proxy. The Warehouse SQL connection itself is not proxied, and Power BI tasks use `options.proxy`.

## Tasks

### OneLake

`onelake.Download` downloads a file from OneLake — set `workspaceId`, `itemId`, and `filePath` (all required). The output includes `uri` (Kestra storage URI) and `size` (bytes).

`onelake.Upload` uploads a file to OneLake — set `workspaceId`, `itemId`, `filePath` (destination path, all required), and `from` (required, a `kestra://` URI). The output includes `uri` (the ABFSS URI of the uploaded file).

`onelake.Delete` deletes a file or folder from OneLake — set `workspaceId`, `itemId`, and `filePath` (all required). Set `recursive: true` to delete a folder recursively (default `false`).

### Warehouse

`warehouse.Query` runs a SQL query against a Fabric Warehouse — set `sqlEndpointId`, `warehouseId`, and `sql` (all required). Set `fetchType` (default `STORE`) to control output: `STORE` writes to internal storage and returns a `uri`, `FETCH` returns `rows`, and `FETCH_ONE` returns a single `row`. The output also includes `size`.

### Data Engineering

`data.engineering.RunNotebook` runs a Fabric notebook — set `workspaceId` and `notebookId` (both required). By default `wait` is `true`; set `wait: false` for fire-and-forget. Control polling with `pollFrequency` (default 5 seconds) and `timeout` (default 1 hour). Pass runtime parameters via `parameters`. The output includes `jobInstanceId` and `status`.

`data.engineering.RunSparkJob` runs a Spark job definition — set `workspaceId` and `sparkJobDefinitionId` (both required). It supports the same `wait`, `pollFrequency`, `timeout`, and `parameters` options as `RunNotebook`. The output includes `jobInstanceId` and `status`.

`data.engineering.RunPipeline` runs a Fabric Data Factory pipeline — set `workspaceId` and `pipelineId` (both required). It supports the same `wait`, `pollFrequency`, `timeout`, and `parameters` options. The output includes `runId` and `status`.

`data.engineering.WaitForJob` waits for a job instance that already exists, for example one started with `wait: false` — set `workspaceId`, `itemId` and `jobInstanceId` (all required). It never submits a job, so it is safe to retry. It supports `pollFrequency` and `timeout`, waits out HTTP 429 and refreshes the access token once on HTTP 401; set `cancelOnKill: true` to cancel the Fabric job when the task is killed. The output includes `jobInstanceId`, `status`, `failureReason`, `startTimeUtc` and `endTimeUtc`; when the job ends in `Failed`, `Cancelled` or `Deduped` the task fails and keeps these outputs, so an `errors` branch can read `failureReason`.

### Power BI

`powerbi.RefreshGroupDataset` starts a refresh of a Power BI dataset in a workspace using the Power BI REST API. Set `groupId` (workspace ID) and `datasetId` (dataset ID), in addition to the legacy Azure credentials.

- `wait` defaults to `false`. When `false`, the task returns `requestId` immediately without polling.
- `pollDuration` defaults to `PT5S` and controls refresh-history polling when `wait: true`.
- `waitDuration` defaults to `PT10M` and bounds the wait for a terminal refresh result.
- `options` accepts the common Kestra HTTP client configuration.
- Connection properties `loginUrl` and `apiUrl` default to `https://login.microsoftonline.com` and `https://api.powerbi.com`, respectively. Empty or unresolved values fall back to these defaults.
- Connection properties `oauthResource` and `oauthScope` default to the public-cloud Power BI resource/scope. Empty or unresolved values fall back to the defaults. For a sovereign cloud, configure all four properties to the matching identity endpoint, API endpoint, resource, and scope.
- `notifyOption` is optional. When omitted, no notification body is added to preserve legacy request behavior. Supported values are `NoNotification`, `MailOnFailure`, and `MailOnCompletion`.

When waiting, output also includes `status`, `extendedStatus`, `refreshType`, `startTime`, and `endTime`. The task succeeds only when the final status is `Completed`. HTTP 429 responses are retried using `pollDuration` and remain bounded by `waitDuration`. If polling receives HTTP 401, the task refreshes the OAuth token and retries that poll once.

The canonical task type is `io.kestra.plugin.microsoft.fabric.powerbi.RefreshGroupDataset`. The former `io.kestra.plugin.powerbi.RefreshGroupDataset` task type is retained as a plugin alias so existing flows can continue to resolve after the standalone Power BI plugin is retired.