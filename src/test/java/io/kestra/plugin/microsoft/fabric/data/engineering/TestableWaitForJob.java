package io.kestra.plugin.microsoft.fabric.data.engineering;

import com.fasterxml.jackson.annotation.JsonIgnore;
import io.kestra.core.runners.RunContext;
import lombok.Builder;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.experimental.SuperBuilder;

import java.util.concurrent.atomic.AtomicInteger;

@SuperBuilder
@Getter
@NoArgsConstructor
public class TestableWaitForJob extends WaitForJob {

    private String fabricApiBaseOverride;
    private String fakeToken;
    // Returned by every token request after the first, to check that a 401 refreshes the token.
    private String refreshedToken;

    @JsonIgnore
    @Builder.Default
    private final AtomicInteger tokenRequests = new AtomicInteger();

    @Override
    protected String fabricApiBase() {
        return fabricApiBaseOverride != null ? fabricApiBaseOverride : super.fabricApiBase();
    }

    @Override
    protected String resolveToken(RunContext runContext) throws Exception {
        if (fakeToken == null) {
            return super.resolveToken(runContext);
        }
        return tokenRequests.getAndIncrement() > 0 && refreshedToken != null ? refreshedToken : fakeToken;
    }
}
