package io.kestra.plugin.microsoft.fabric;

import com.azure.core.credential.AccessToken;
import com.azure.core.credential.TokenCredential;
import com.azure.core.credential.TokenRequestContext;
import com.azure.core.util.Configuration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.microsoft.fabric.onelake.Delete;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;
import reactor.core.publisher.Mono;

import java.net.Proxy;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.UUID;

import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class FabricProxyTest {

    @Inject
    private RunContextFactory runContextFactory;

    private AbstractFabricConnection task(ProxyConfiguration proxy) {
        return Delete.builder()
            .id(UUID.randomUUID().toString())
            .type(Delete.class.getName())
            .tenantId(Property.ofValue(UUID.randomUUID().toString()))
            .clientId(Property.ofValue(UUID.randomUUID().toString()))
            .clientSecret(Property.ofValue("secret"))
            .workspaceId(Property.ofValue("ws"))
            .itemId(Property.ofValue("item"))
            .filePath(Property.ofValue("a.csv"))
            .proxy(proxy)
            .build();
    }

    private static ProxyConfiguration.ProxyConfigurationBuilder proxyTo(int port, String password) {
        return ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(port))
            .username(Property.ofValue("user"))
            .password(Property.ofValue(password));
    }

    @Test
    void tokenRequest_reachesProxyWithCredentials() throws Exception {
        try (var proxy = new AuthenticatedProxy("user", "pass")) {
            var task = task(proxyTo(proxy.port(), "pass").build());
            var credentials = task.credentials(runContextFactory.of());

            assertThrows(Exception.class, () ->
                credentials.getTokenSync(new TokenRequestContext().addScopes("https://api.fabric.microsoft.com/.default")));

            assertThat(proxy.authenticatedRequests(), hasItem(containsString("CONNECT login.microsoftonline.com:443")));
            assertThat(proxy.challengedRequests(), empty());
        }
    }

    @Test
    void oneLakeRequest_reachesProxyWithCredentials() throws Exception {
        TokenCredential stub = ctx -> Mono.just(new AccessToken("fake-token", OffsetDateTime.now().plusHours(1)));

        try (var proxy = new AuthenticatedProxy("user", "pass")) {
            var task = task(proxyTo(proxy.port(), "pass").build());
            var client = task.oneLakeClient(runContextFactory.of(), stub);

            assertThrows(Exception.class, () -> client.getFileSystemClient("ws").getFileClient("item/Files/a.csv").exists());

            assertThat(proxy.challengedRequests(), empty());
            assertThat(proxy.authenticatedRequests().stream().filter(r -> r.startsWith("CONNECT onelake.")).toList().size(), allOf(greaterThanOrEqualTo(1), lessThanOrEqualTo(2)));
        }
    }

    @Test
    void oneLakeRequest_withWrongPassword_neverAuthenticates() throws Exception {
        TokenCredential stub = ctx -> Mono.just(new AccessToken("fake-token", OffsetDateTime.now().plusHours(1)));

        try (var proxy = new AuthenticatedProxy("user", "pass")) {
            var task = task(proxyTo(proxy.port(), "wrong").build());
            var client = task.oneLakeClient(runContextFactory.of(), stub);

            var start = System.nanoTime();
            var e = assertThrows(Exception.class, () -> task.withProxyDiagnostics(runContextFactory.of(),
                () -> client.getFileSystemClient("ws").getFileClient("item/Files/a.csv").exists()));

            assertThat(e.getMessage(), allOf(containsString("proxy"), containsString("407"), containsString("proxy.password"), not(containsString("wrong"))));
            assertThat(Duration.ofNanos(System.nanoTime() - start), lessThan(Duration.ofSeconds(10)));
            assertThat(proxy.authenticatedRequests(), empty());
            assertThat(proxy.challengedRequests().size(), lessThanOrEqualTo(2));
        }
    }

    @Test
    void oneLakeTokenStep_withWrongPassword_failsFast() throws Exception {
        try (var proxy = new AuthenticatedProxy("user", "pass")) {
            var task = task(proxyTo(proxy.port(), "wrong").build());
            var runContext = runContextFactory.of();
            var client = task.oneLakeClient(runContext, task.credentials(runContext));

            var start = System.nanoTime();
            var e = assertThrows(Exception.class, () -> task.withProxyDiagnostics(runContext,
                () -> client.getFileSystemClient("ws").getFileClient("item/Files/a.csv").exists()));

            assertThat(e.getMessage(), allOf(containsString("proxy"), containsString("407"), containsString("proxy.password"), not(containsString("wrong"))));
            assertThat(Duration.ofNanos(System.nanoTime() - start), lessThan(Duration.ofSeconds(10)));
            assertThat(proxy.authenticatedRequests(), empty());
            assertThat(proxy.challengedRequests().stream().filter(r -> r.contains("login.microsoftonline.com")).toList().size(), lessThanOrEqualTo(6));
        }
    }

    @Test
    void environmentProxy_doesNotOverrideTaskProxy() throws Exception {
        var configuration = Configuration.getGlobalConfiguration();
        try (var taskProxy = new AuthenticatedProxy("user", "pass"); var envProxy = new AuthenticatedProxy("other", "other")) {
            configuration.put("https.proxyHost", "127.0.0.1");
            configuration.put("https.proxyPort", String.valueOf(envProxy.port()));
            configuration.put("http.proxyHost", "127.0.0.1");
            configuration.put("http.proxyPort", String.valueOf(envProxy.port()));

            var task = task(proxyTo(taskProxy.port(), "pass").build());
            var client = task.oneLakeClient(runContextFactory.of(), ctx -> Mono.just(new AccessToken("fake-token", OffsetDateTime.now().plusHours(1))));

            assertThrows(Exception.class, () -> client.getFileSystemClient("ws").getFileClient("item/Files/a.csv").exists());

            assertThat(taskProxy.authenticatedRequests(), not(empty()));
            assertThat(envProxy.authenticatedRequests(), empty());
            assertThat(envProxy.challengedRequests(), empty());
        } finally {
            configuration.remove("https.proxyHost");
            configuration.remove("https.proxyPort");
            configuration.remove("http.proxyHost");
            configuration.remove("http.proxyPort");
        }
    }

    @Test
    void noProxy_orEmptyAddress_meansNoProxy() throws Exception {
        var runContext = runContextFactory.of();

        assertThat(task(null).renderProxy(runContext).isPresent(), is(false));
        assertThat(task(ProxyConfiguration.builder().address(Property.ofValue(" ")).build()).renderProxy(runContext).isPresent(), is(false));
        assertThat(task(null).azureHttpClient(runContext).isPresent(), is(false));
    }

    @Test
    void addressWithoutPort_fails() {
        var proxy = ProxyConfiguration.builder()
            .type(Property.ofValue(Proxy.Type.HTTP))
            .address(Property.ofValue("127.0.0.1"))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(proxy).renderProxy(runContextFactory.of()));
        assertThat(e.getMessage(), containsString("proxy.port"));
    }

    @Test
    void addressWithDefaultType_failsWithClearMessage() {
        var proxy = ProxyConfiguration.builder()
            .address(Property.ofValue("127.0.0.1"))
            .port(Property.ofValue(3128))
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task(proxy).renderProxy(runContextFactory.of()));
        assertThat(e.getMessage(), containsString("proxy.type"));
    }

    @Test
    void httpAndSocks_areAccepted() throws Exception {
        var runContext = runContextFactory.of();
        for (var type : new Proxy.Type[]{Proxy.Type.HTTP, Proxy.Type.SOCKS}) {
            var proxy = ProxyConfiguration.builder()
                .type(Property.ofValue(type))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(1080))
                .build();

            var rendered = task(proxy).renderProxy(runContext).orElseThrow();
            assertThat(rendered.type(), is(type));
            assertThat(task(proxy).azureHttpClient(runContext).isPresent(), is(true));
        }
    }
}
