package io.kestra.plugin.microsoft.fabric;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;
import com.azure.core.exception.HttpResponseException;
import com.azure.core.http.HttpClient;
import com.azure.core.http.HttpPipelineCallContext;
import com.azure.core.http.HttpPipelineNextPolicy;
import com.azure.core.http.HttpPipelinePosition;
import com.azure.core.http.HttpResponse;
import com.azure.core.http.netty.NettyAsyncHttpClientBuilder;
import com.azure.core.http.policy.ExponentialBackoffOptions;
import com.azure.core.http.policy.HttpPipelinePolicy;
import com.azure.core.http.policy.RequestRetryCondition;
import com.azure.core.http.policy.RetryOptions;
import com.azure.core.util.Configuration;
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
import io.netty.handler.proxy.ProxyConnectException;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.SuperBuilder;
import org.slf4j.Logger;
import reactor.core.publisher.Mono;
import reactor.netty.transport.ProxyProvider;

import java.net.InetSocketAddress;
import java.net.Proxy;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.function.Predicate;

@SuperBuilder
@ToString
@EqualsAndHashCode
@Getter
@NoArgsConstructor
public abstract class AbstractFabricConnection extends Task {

    // Matched as a regex by reactor-netty: managed identity (IMDS) and loopback endpoints must stay direct.
    private static final String NON_PROXY_HOSTS = "169\\.254\\.169\\.254|localhost|127\\.0\\.0\\.1|::1|0:0:0:0:0:0:0:1";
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
            `SOCKS` is supported for token requests and OneLake only: Data Engineering tasks require `type: HTTP`.
            The managed identity endpoint (169.254.169.254) and loopback addresses always bypass the proxy.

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
            azureHttpClient(runContext).ifPresent(client -> builder.httpClient(client).retryOptions(proxyAwareRetryOptions()));
            return builder.build();
        }
        var builder = new DefaultAzureCredentialBuilder();
        azureHttpClient(runContext).ifPresent(client -> builder.httpClient(client).retryOptions(proxyAwareRetryOptions()));
        return builder.build();
    }

    protected DataLakeServiceClient oneLakeClient(RunContext runContext, TokenCredential credential) throws Exception {
        var logger = runContext.logger();
        var rProxy = renderProxy(runContext);
        var builder = new DataLakeServiceClientBuilder()
            .endpoint(ONELAKE_ENDPOINT)
            .credential(rProxy.map(p -> failFastOnProxyFailure(credential, p, logger)).orElse(credential));
        azureHttpClient(runContext).ifPresent(builder::httpClient);
        rProxy.ifPresent(p -> builder.addPolicy(failFastOnProxyFailure(p, logger)));
        return builder.buildClient();
    }

    /** Rethrows a proxy or tunnel failure with a message naming the proxy instead of the raw Netty error. */
    protected <T> T withProxyDiagnostics(RunContext runContext, Callable<T> call) throws Exception {
        try {
            return call.call();
        } catch (Exception e) {
            if (e instanceof ProxyConnectionException) {
                throw e;
            }
            if (proxy != null && isProxyFailure(e)) {
                runContext.logger().debug("Proxy connection failure", e);
                throw proxyConnectionException(renderProxy(runContext).orElse(null), e);
            }
            throw e;
        }
    }

    /** The returned exception deliberately has no cause: the retry policies walk it looking for an IOException. */
    private static ProxyConnectionException proxyConnectionException(RenderedProxy rProxy, Throwable original) {
        var where = rProxy == null ? "" : " " + rProxy.address() + ":" + rProxy.port();
        if (isProxyAuthenticationFailure(original)) {
            return new ProxyConnectionException("Could not connect through the proxy" + where
                + ": the proxy rejected the credentials (HTTP 407). Check proxy.username and proxy.password.");
        }
        return new ProxyConnectionException("Could not connect through the proxy" + where + ": " + shortReason(original)
            + ". Check that the proxy allows HTTPS CONNECT to the Microsoft Entra ID and Fabric hosts.");
    }

    private static String shortReason(Throwable throwable) {
        for (var t = throwable; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof ProxyConnectException && t.getMessage() != null) {
                var message = t.getMessage();
                var idx = message.lastIndexOf("status:");
                return (idx >= 0 ? message.substring(idx) : message).strip();
            }
        }
        return "the proxy refused the connection";
    }

    private static boolean isProxyAuthenticationFailure(Throwable throwable) {
        for (var t = throwable; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof ProxyConnectException && t.getMessage() != null && t.getMessage().contains("status: 407")) {
                return true;
            }
            if (t instanceof HttpResponseException h && h.getResponse() != null && h.getResponse().getStatusCode() == 407) {
                return true;
            }
        }
        return false;
    }

    /**
     * The storage client retries a failed tunnel for about a minute on its own retry policy, which does not
     * accept a retry condition and walks the cause chain for an IOException: convert the failure inside each
     * attempt into an exception that carries no cause.
     */
    private static TokenCredential failFastOnProxyFailure(TokenCredential delegate, RenderedProxy rProxy, Logger logger) {
        return new TokenCredential() {
            @Override
            public Mono<AccessToken> getToken(TokenRequestContext context) {
                return delegate.getToken(context).onErrorMap(AbstractFabricConnection::isProxyFailure, this::mapped);
            }

            @Override
            public AccessToken getTokenSync(TokenRequestContext context) {
                try {
                    return delegate.getTokenSync(context);
                } catch (RuntimeException e) {
                    throw isProxyFailure(e) ? mapped(e) : e;
                }
            }

            private ProxyConnectionException mapped(Throwable e) {
                logger.debug("Proxy connection failure", e);
                return proxyConnectionException(rProxy, e);
            }
        };
    }

    private static HttpPipelinePolicy failFastOnProxyFailure(RenderedProxy rProxy, Logger logger) {
        return new HttpPipelinePolicy() {
            @Override
            public Mono<HttpResponse> process(HttpPipelineCallContext context, HttpPipelineNextPolicy next) {
                return next.process().onErrorMap(AbstractFabricConnection::isProxyFailure, e -> {
                    logger.debug("Proxy connection failure", e);
                    return proxyConnectionException(rProxy, e);
                });
            }

            @Override
            public HttpPipelinePosition getPipelinePosition() {
                return HttpPipelinePosition.PER_RETRY;
            }
        };
    }

    protected static class ProxyConnectionException extends RuntimeException {
        ProxyConnectionException(String message) {
            super(message);
        }
    }

    private static boolean isProxyFailure(Throwable throwable) {
        for (var t = throwable; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof ProxyConnectException) {
                return true;
            }
            if (t instanceof HttpResponseException h && h.getResponse() != null && h.getResponse().getStatusCode() == 407) {
                return true;
            }
        }
        return false;
    }

    /** Same default retry behaviour as the SDK, except a proxy failure is never retried. */
    private static RetryOptions proxyAwareRetryOptions() {
        Predicate<RequestRetryCondition> condition = c -> {
            if (c.getThrowable() != null) {
                return !isProxyFailure(c.getThrowable());
            }
            var response = c.getResponse();
            if (response == null) {
                return false;
            }
            var status = response.getStatusCode();
            return status == 408 || status == 429 || (status >= 500 && status != 501 && status != 505);
        };
        return new RetryOptions(new ExponentialBackoffOptions()).setShouldRetryCondition(condition);
    }

    /**
     * Builds the reactor-netty client ourselves instead of passing credentials through ProxyOptions: the Azure
     * proxy handler is challenge-based (first CONNECT unauthenticated, 407, then retried), whereas Netty's own
     * handler sends Proxy-Authorization on the first CONNECT.
     */
    protected Optional<HttpClient> azureHttpClient(RunContext runContext) throws IllegalVariableEvaluationException {
        return renderProxy(runContext).map(rProxy -> {
            var reactorClient = reactor.netty.http.client.HttpClient.create().proxy(spec -> {
                var builder = spec
                    .type(rProxy.type() == Proxy.Type.SOCKS ? ProxyProvider.Proxy.SOCKS5 : ProxyProvider.Proxy.HTTP)
                    .address(new InetSocketAddress(rProxy.address(), rProxy.port()));
                if (rProxy.username() != null && rProxy.password() != null) {
                    builder.username(rProxy.username()).password(user -> rProxy.password());
                }
                builder.nonProxyHosts(NON_PROXY_HOSTS);
            });
            // build() would otherwise read HTTP(S)_PROXY from the global configuration and override the task proxy
            return new NettyAsyncHttpClientBuilder(reactorClient).configuration(Configuration.NONE).build();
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
        return withProxyDiagnostics(runContext, () -> cred.getTokenSync(ctx).getToken());
    }

    protected String warehouseToken(RunContext runContext) throws Exception {
        var cred = credentials(runContext);
        var ctx = new TokenRequestContext().addScopes("https://database.windows.net/.default");
        return withProxyDiagnostics(runContext, () -> cred.getTokenSync(ctx).getToken());
    }
}
