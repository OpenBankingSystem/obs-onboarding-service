package ua.obs.onboarding.opening;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.HttpClient;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.json.JsonMapper;

class HttpOpeningProviderTest {
    private HttpServer server;
    private java.util.concurrent.ExecutorService executor;
    private final JsonMapper json = JsonMapper.builder().findAndAddModules().build();

    @BeforeEach void start() throws IOException {
        server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        executor = Executors.newVirtualThreadPerTaskExecutor();
        server.setExecutor(executor);
        server.start();
    }
    @AfterEach void stop() { server.stop(0); executor.shutdownNow(); }

    @Test void transportsStableOperationEnvelopeAndIdempotencyKeyWithoutRewriting() {
        AtomicReference<String> payload = new AtomicReference<>();
        AtomicReference<String> key = new AtomicReference<>();
        AtomicReference<String> requestId = new AtomicReference<>();
        OpeningProvider.OperationRequest request = operation();
        server.createContext("/provider/operations", exchange -> {
            payload.set(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            key.set(exchange.getRequestHeaders().getFirst("Idempotency-Key"));
            requestId.set(exchange.getRequestHeaders().getFirst("X-Request-Id"));
            respond(exchange, 200, "application/json", json.writeValueAsBytes(new OpeningProvider.ProviderResult(
                    request.requestId(), request.applicationId(), request.operation(), request.snapshotHash(),
                    OpeningProvider.Status.PENDING, "challenge-reference", null, null, null, null, null, null)));
        });
        OpeningProvider.ProviderResult result = provider(4096, Duration.ofSeconds(2)).execute(request);
        assertThat(result.requestId()).isEqualTo(request.requestId());
        assertThat(result.reference()).isEqualTo("challenge-reference");
        assertThat(key.get()).isEqualTo(request.idempotencyKey());
        assertThat(requestId.get()).isEqualTo(request.requestId().toString());
        assertThat(json.readValue(payload.get(), OpeningProvider.OperationRequest.class)).isEqualTo(request);
    }

    @Test void sendsActivationInvitationAndRequiresAMatchingAcceptance() {
        var invitation = new OpeningProvider.ActivationInvitation(UUID.randomUUID(), "+380501234567", "bank.user", "secret-value",
                java.time.Instant.parse("2027-01-01T00:00:00Z"));
        AtomicReference<UUID> answer = new AtomicReference<>(invitation.onboardingId());
        AtomicReference<Boolean> accepted = new AtomicReference<>(true);
        AtomicReference<String> payload = new AtomicReference<>();
        server.createContext("/provider/activation-invitations", exchange -> {
            payload.set(exchange.getRequestHeaders().getFirst("Idempotency-Key") + new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            respond(exchange, 200, "application/json", json.writeValueAsBytes(new OpeningProvider.InvitationReceipt(answer.get(), accepted.get())));
        });
        var provider = provider(4096, Duration.ofSeconds(2));
        assertThat(provider.deliverActivation("key-1", invitation).accepted()).isTrue();
        assertThat(payload.get()).startsWith("key-1").contains("+380501234567", "secret-value");
        accepted.set(false);
        assertThatThrownBy(() -> provider.deliverActivation("key-1", invitation)).hasMessage("OPENING_PROVIDER_RESPONSE_INVALID");
        accepted.set(true); answer.set(UUID.randomUUID());
        assertThatThrownBy(() -> provider.deliverActivation("key-1", invitation)).hasMessage("OPENING_PROVIDER_RESPONSE_INVALID");
    }

    @Test void refusesRedirectsAndDoesNotExposeBankResponseBody() {
        server.createContext("/provider/operations", exchange -> {
            exchange.getResponseHeaders().set("Location", "/private-result");
            respond(exchange, 302, "application/json", "private-bank-error-and-otp".getBytes(StandardCharsets.UTF_8));
        });
        assertThatThrownBy(() -> provider(4096, Duration.ofSeconds(2)).execute(operation()))
                .isInstanceOf(OpeningException.class).hasMessage("OPENING_PROVIDER_UNAVAILABLE")
                .hasMessageNotContaining("private-bank-error");
    }

    @Test void boundsResponseWhileStreamingBeforeDeserialization() {
        server.createContext("/provider/operations", exchange -> respond(exchange, 200, "application/json", new byte[8192]));
        assertThatThrownBy(() -> provider(1024, Duration.ofSeconds(2)).execute(operation()))
                .isInstanceOf(OpeningException.class).hasMessage("OPENING_PROVIDER_UNAVAILABLE");
    }

    @Test void refusesDuplicateJsonFieldsAndNonJsonResponses() {
        AtomicReference<String> type = new AtomicReference<>("application/json");
        server.createContext("/provider/operations", exchange -> respond(exchange, 200, type.get(),
                "{\"status\":\"PENDING\",\"status\":\"COMPLETED\"}".getBytes(StandardCharsets.UTF_8)));
        HttpOpeningProvider provider = provider(4096, Duration.ofSeconds(2));
        assertThatThrownBy(() -> provider.execute(operation())).hasMessage("OPENING_PROVIDER_RESPONSE_INVALID");
        type.set("text/html");
        assertThatThrownBy(() -> provider.execute(operation())).hasMessage("OPENING_PROVIDER_RESPONSE_INVALID");
    }

    @Test void totalDeadlineIncludesDelayedBody() {
        server.createContext("/provider/operations", exchange -> {
            exchange.getResponseHeaders().set("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, 0);
            try { Thread.sleep(1000); }
            catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); }
            exchange.close();
        });
        long started = System.nanoTime();
        assertThatThrownBy(() -> provider(4096, Duration.ofMillis(150)).execute(operation()))
                .hasMessage("OPENING_PROVIDER_UNAVAILABLE");
        assertThat(Duration.ofNanos(System.nanoTime() - started)).isLessThan(Duration.ofSeconds(1));
    }

    @Test void enabledConfigurationRequiresHttpsMtlsAndBoundedTimeout() {
        assertThatThrownBy(() -> settings("http://bank.test/provider", "opening-provider", Duration.ofSeconds(10)))
                .hasMessage("OPENING_PROVIDER_REQUIRES_HTTPS_ENDPOINT");
        assertThatThrownBy(() -> settings("https://user:secret@bank.test/provider", "opening-provider", Duration.ofSeconds(10)))
                .hasMessage("OPENING_PROVIDER_REQUIRES_HTTPS_ENDPOINT");
        assertThatThrownBy(() -> settings("https://bank.test/provider", "", Duration.ofSeconds(10)))
                .hasMessage("OPENING_PROVIDER_REQUIRES_MTLS_BUNDLE");
        assertThatThrownBy(() -> settings("https://bank.test/provider", "opening-provider", Duration.ofSeconds(16)))
                .hasMessage("OPENING_PROVIDER_TIMEOUT_OUT_OF_RANGE");
    }

    private static OpeningProviderSettings settings(String url, String bundle, Duration timeout) {
        return new OpeningProviderSettings(true, URI.create(url), bundle, timeout, 4096);
    }
    private HttpOpeningProvider provider(int maximum, Duration timeout) {
        // Loopback HTTP exists only in this test seam; the public constructor requires an mTLS bundle.
        OpeningProviderSettings settings = new OpeningProviderSettings(false,
                URI.create("http://127.0.0.1:" + server.getAddress().getPort() + "/provider"), "test", timeout, maximum);
        return new HttpOpeningProvider(settings, HttpClient.newBuilder().followRedirects(HttpClient.Redirect.NEVER).build());
    }
    private static OpeningProvider.OperationRequest operation() {
        return new OpeningProvider.OperationRequest(UUID.randomUUID(), UUID.randomUUID(), 3,
                OpeningProvider.Operation.SEND_OTP, "opening-test-operation", "a".repeat(64), null, null, null);
    }
    private static void respond(HttpExchange exchange, int status, String type, byte[] bytes) throws IOException {
        exchange.getResponseHeaders().set("Content-Type", type);
        exchange.sendResponseHeaders(status, bytes.length);
        try (java.io.OutputStream body = exchange.getResponseBody()) { body.write(bytes); }
        exchange.close();
    }
}
