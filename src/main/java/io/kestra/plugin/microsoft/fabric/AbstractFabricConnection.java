package io.kestra.plugin.microsoft.fabric;

import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;
import com.azure.core.http.HttpClient;
import com.azure.core.http.ProxyOptions;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.identity.ClientSecretCredentialBuilder;
import com.azure.identity.DefaultAzureCredentialBuilder;
import com.azure.storage.file.datalake.DataLakeServiceClient;
import com.azure.storage.file.datalake.DataLakeServiceClientBuilder;
import io.kestra.core.exceptions.IllegalVariableEvaluationException;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.models.annotations.PluginProperty;
import io.kestra.core.models.property.Property;
import io.kestra.core.models.tasks.Task;
import io.kestra.core.runners.RunContext;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;

import java.net.InetSocketAddress;
import java.net.Proxy;
import java.util.Optional;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractFabricConnection extends Task {

    private static final String ONELAKE_ENDPOINT = "https://onelake.dfs.fabric.microsoft.com";

    @Schema(title = "Tenant ID", description = "Azure Active Directory tenant ID for authentication")
    @PluginProperty(group = "connection")
    protected Property<String> tenantId;

    @Schema(title = "Client ID", description = "Service principal client (application) ID")
    @PluginProperty(group = "connection")
    protected Property<String> clientId;

    @Schema(
        title = "Client Secret",
        description = "Service principal client secret. When both clientId and clientSecret are provided, service principal authentication is used; otherwise DefaultAzureCredential is used."
    )
    @PluginProperty(group = "connection", secret = true)
    protected Property<String> clientSecret;

    @Schema(
        title = "Proxy",
        description = """
            Proxy used to reach Microsoft Entra ID (token requests), OneLake and the Data Engineering REST API.
            The proxy only applies when `address` is set; `port` is then required and `type` must be `HTTP` or `SOCKS`
            (the default `DIRECT` is rejected). Username and password are used only when both are set.

            The Warehouse SQL connection of the `Query` task does not use the proxy, only its token request does.
            With `DefaultAzureCredential`, the process-based sources (Azure CLI, Azure PowerShell, azd) are not proxied.
            Power BI tasks are configured through `options.proxy` instead.
            """
    )
    @PluginProperty(group = "connection")
    protected ProxyConfiguration proxy;

    protected TokenCredential credentials(RunContext runContext) throws Exception {
        var rTenantId = runContext.render(tenantId).as(String.class).orElse(null);
        var rClientId = runContext.render(clientId).as(String.class).orElse(null);
        var rClientSecret = runContext.render(clientSecret).as(String.class).orElse(null);

        if (rTenantId != null && rClientId != null && rClientSecret != null) {
            var builder = new ClientSecretCredentialBuilder()
                .tenantId(rTenantId)
                .clientId(rClientId)
                .clientSecret(rClientSecret);
            azureHttpClient(runContext).ifPresent(builder::httpClient);
            return builder.build();
        }
        var builder = new DefaultAzureCredentialBuilder();
        azureHttpClient(runContext).ifPresent(builder::httpClient);
        return builder.build();
    }

    protected DataLakeServiceClient oneLakeClient(RunContext runContext, TokenCredential credential) throws Exception {
        var builder = new DataLakeServiceClientBuilder()
            .endpoint(ONELAKE_ENDPOINT)
            .credential(credential);
        azureHttpClient(runContext).ifPresent(builder::httpClient);
        return builder.buildClient();
    }

    protected Optional<HttpClient> azureHttpClient(RunContext runContext) throws IllegalVariableEvaluationException {
        return renderProxy(runContext).map(rProxy -> {
            var options = new ProxyOptions(
                rProxy.type() == Proxy.Type.SOCKS ? ProxyOptions.Type.SOCKS5 : ProxyOptions.Type.HTTP,
                new InetSocketAddress(rProxy.address(), rProxy.port())
            );
            if (rProxy.username() != null && rProxy.password() != null) {
                options.setCredentials(rProxy.username(), rProxy.password());
            }
            return new NettyAsyncHttpClientBuilder().proxy(options).build();
        });
    }

    protected Optional<RenderedProxy> renderProxy(RunContext runContext) throws IllegalVariableEvaluationException {
        if (proxy == null) {
            return Optional.empty();
        }

        var rAddress = runContext.render(proxy.getAddress()).as(String.class).orElse(null);
        if (rAddress == null || rAddress.isBlank()) {
            return Optional.empty();
        }

        var rType = runContext.render(proxy.getType()).as(Proxy.Type.class).orElse(Proxy.Type.DIRECT);
        if (rType == Proxy.Type.DIRECT) {
            throw new IllegalArgumentException("'proxy.address' is set but 'proxy.type' is DIRECT: set 'proxy.type' to HTTP or SOCKS");
        }

        var rPort = runContext.render(proxy.getPort()).as(Integer.class)
            .orElseThrow(() -> new IllegalArgumentException("A proxy port is required when a proxy address is set ('proxy.port')"));

        return Optional.of(new RenderedProxy(
            rType,
            rAddress,
            rPort,
            runContext.render(proxy.getUsername()).as(String.class).orElse(null),
            runContext.render(proxy.getPassword()).as(String.class).orElse(null)
        ));
    }

    protected record RenderedProxy(Proxy.Type type, String address, int port, String username, String password) {
        @Override
        public String toString() {
            return "RenderedProxy[type=" + type + ", address=" + address + ", port=" + port + "]";
        }
    }

    protected String bearerToken(RunContext runContext) throws Exception {
        var cred = credentials(runContext);
        var ctx = new TokenRequestContext().addScopes("https://api.fabric.microsoft.com/.default");
        return cred.getTokenSync(ctx).getToken();
    }

    protected String warehouseToken(RunContext runContext) throws Exception {
        var cred = credentials(runContext);
        var ctx = new TokenRequestContext().addScopes("https://database.windows.net/.default");
        return cred.getTokenSync(ctx).getToken();
    }
}
