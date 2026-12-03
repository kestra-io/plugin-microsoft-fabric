package io.kestra.plugin.microsoft.fabric.data.engineering;

import com.github.tomakehurst.wiremock.WireMockServer;
import com.github.tomakehurst.wiremock.core.WireMockConfiguration;
import io.kestra.core.http.client.configurations.ProxyConfiguration;
import io.kestra.core.junit.annotations.KestraTest;
import io.kestra.core.models.property.Property;
import io.kestra.core.runners.RunContextFactory;
import io.kestra.plugin.microsoft.fabric.AuthenticatedProxy;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;

import java.net.Proxy;
import java.time.Duration;
import java.util.UUID;

import static com.github.tomakehurst.wiremock.client.WireMock.*;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.hamcrest.Matchers.*;
import static org.junit.jupiter.api.Assertions.assertThrows;

@KestraTest
class RunPipelineProxyTest {

    @Inject
    private RunContextFactory runContextFactory;

    private static WireMockServer wireMock;

    @BeforeAll
    static void startWireMock() {
        wireMock = new WireMockServer(WireMockConfiguration.options().dynamicPort());
        wireMock.start();
    }

    @AfterAll
    static void stopWireMock() {
        wireMock.stop();
    }

    private TestableRunPipeline task(String workspaceId, String pipelineId, int proxyPort, String password) {
        return TestableRunPipeline.builder()
            .id(UUID.randomUUID().toString())
            .type(RunPipeline.class.getName())
            .workspaceId(Property.ofValue(workspaceId))
            .pipelineId(Property.ofValue(pipelineId))
            .wait(Property.ofValue(true))
            .pollFrequency(Property.ofValue(Duration.ofMillis(100)))
            .timeout(Property.ofValue(Duration.ofSeconds(10)))
            .fabricApiBaseOverride("http://localhost:" + wireMock.port() + "/v1")
            .fakeToken("test-token")
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.HTTP))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(proxyPort))
                .username(Property.ofValue("user"))
                .password(Property.ofValue(password))
                .build())
            .build();
    }

    @Test
    void submitAndPoll_goThroughAuthenticatedProxy() throws Exception {
        var workspaceId = UUID.randomUUID().toString();
        var pipelineId = UUID.randomUUID().toString();
        var runId = UUID.randomUUID().toString();
        var jobPath = "/v1/workspaces/" + workspaceId + "/items/" + pipelineId + "/jobs/instances";
        var pollPath = "/v1/jobs/instances/" + runId;

        wireMock.stubFor(post(urlPathEqualTo(jobPath))
            .willReturn(aResponse().withStatus(202).withHeader("Location", "http://localhost:" + wireMock.port() + pollPath)));
        wireMock.stubFor(get(urlEqualTo(pollPath))
            .willReturn(okJson("{\"id\":\"" + runId + "\",\"status\":\"Completed\"}")));

        try (var proxy = new AuthenticatedProxy("user", "pass")) {
            var output = task(workspaceId, pipelineId, proxy.port(), "pass").run(runContextFactory.of());

            assertThat(output.getStatus(), is("Completed"));
            assertThat(proxy.challengedRequests(), not(empty()));
            assertThat(proxy.authenticatedRequests(), hasItem(containsString("POST http://localhost:" + wireMock.port() + jobPath)));
            assertThat(proxy.authenticatedRequests(), hasItem(containsString("GET http://localhost:" + wireMock.port() + pollPath)));
        }
    }

    @Test
    void wrongProxyPassword_failsWithoutReachingFabric() throws Exception {
        var workspaceId = UUID.randomUUID().toString();
        var pipelineId = UUID.randomUUID().toString();

        try (var proxy = new AuthenticatedProxy("user", "pass")) {
            var task = task(workspaceId, pipelineId, proxy.port(), "wrong");

            assertThrows(Exception.class, () -> task.run(runContextFactory.of()));

            assertThat(proxy.authenticatedRequests(), empty());
        }
    }

    @Test
    void socksProxy_isRejected() {
        var task = TestableRunPipeline.builder()
            .id(UUID.randomUUID().toString())
            .type(RunPipeline.class.getName())
            .workspaceId(Property.ofValue("ws"))
            .pipelineId(Property.ofValue("pipeline"))
            .fabricApiBaseOverride("http://localhost:" + wireMock.port() + "/v1")
            .fakeToken("test-token")
            .proxy(ProxyConfiguration.builder()
                .type(Property.ofValue(Proxy.Type.SOCKS))
                .address(Property.ofValue("127.0.0.1"))
                .port(Property.ofValue(1080))
                .build())
            .build();

        var e = assertThrows(IllegalArgumentException.class, () -> task.run(runContextFactory.of()));

        assertThat(e.getMessage(), containsString("proxy.type: HTTP"));
    }
}
