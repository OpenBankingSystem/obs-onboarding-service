package ua.obs.onboarding.opening;

import java.io.ByteArrayOutputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.security.KeyStore;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Flow;
import java.util.concurrent.TimeUnit;
import javax.net.ssl.SSLParameters;
import org.springframework.boot.ssl.SslBundle;
import org.springframework.boot.ssl.SslBundles;
import org.springframework.http.HttpStatus;
import tools.jackson.core.StreamReadFeature;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.json.JsonMapper;
import ua.obs.onboarding.opening.OpeningModels.Catalog;
import ua.obs.tls.HybridTls;

/** Authenticated, bounded transport to the bank's SMS/Diia/KYC/provisioning adapter. */
public final class HttpOpeningProvider implements OpeningProvider {
    private static final int MAX_REQUEST_BYTES = 32 * 1024 * 1024;
    private final HttpClient client;
    private final URI endpoint;
    private final Duration timeout;
    private final int maximumResponse;
    private final JsonMapper json = JsonMapper.builder().findAndAddModules()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES).build();

    public HttpOpeningProvider(OpeningProviderSettings settings, SslBundles bundles) {
        this(settings, secureClient(settings, bundles));
    }

    // Package visibility permits transport tests; production always uses the mTLS constructor.
    HttpOpeningProvider(OpeningProviderSettings settings, HttpClient client) {
        this.client = client;
        String base = settings.endpoint().toASCIIString();
        this.endpoint = URI.create(base.endsWith("/") ? base : base + "/");
        this.timeout = settings.timeout();
        this.maximumResponse = settings.maxResponseBytes();
    }

    @Override public boolean configured() { return true; }

    @Override public Catalog catalog() {
        HttpRequest request = HttpRequest.newBuilder(endpoint.resolve("catalog"))
                .timeout(timeout).header("Accept", "application/json").GET().build();
        return exchange(request, Catalog.class);
    }

    @Override public ProviderResult execute(OperationRequest operation) {
        byte[] payload;
        try { payload = json.writeValueAsBytes(operation); }
        catch (RuntimeException invalid) { throw failure("OPENING_PROVIDER_REQUEST_INVALID"); }
        if (payload.length > MAX_REQUEST_BYTES) throw failure("OPENING_PROVIDER_REQUEST_TOO_LARGE");
        HttpRequest request = HttpRequest.newBuilder(endpoint.resolve("operations"))
                .timeout(timeout).header("Accept", "application/json")
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", operation.idempotencyKey())
                .header("X-Request-Id", operation.requestId().toString())
                .POST(HttpRequest.BodyPublishers.ofByteArray(payload)).build();
        return exchange(request, ProviderResult.class);
    }

    @Override public InvitationReceipt deliverActivation(String idempotencyKey, ActivationInvitation invitation) {
        HttpRequest request = HttpRequest.newBuilder(endpoint.resolve("activation-invitations"))
                .timeout(timeout).header("Accept", "application/json")
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", idempotencyKey)
                .POST(HttpRequest.BodyPublishers.ofByteArray(json.writeValueAsBytes(invitation))).build();
        InvitationReceipt receipt = exchange(request, InvitationReceipt.class);
        if (!invitation.onboardingId().equals(receipt.onboardingId()) || !receipt.accepted())
            throw failure("OPENING_PROVIDER_RESPONSE_INVALID");
        return receipt;
    }

    private <T> T exchange(HttpRequest request, Class<T> responseType) {
        CompletableFuture<HttpResponse<byte[]>> pending = client.sendAsync(request,
                information -> new LimitedBodySubscriber(maximumResponse));
        try {
            HttpResponse<byte[]> response = pending.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            if (response.statusCode() != 200) throw failure("OPENING_PROVIDER_UNAVAILABLE");
            String type = response.headers().firstValue("Content-Type").orElse("");
            if (!type.split(";", 2)[0].trim().equalsIgnoreCase("application/json"))
                throw failure("OPENING_PROVIDER_RESPONSE_INVALID");
            try { return json.readValue(response.body(), responseType); }
            catch (RuntimeException invalid) { throw failure("OPENING_PROVIDER_RESPONSE_INVALID"); }
        } catch (OpeningException failure) {
            throw failure;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw failure("OPENING_PROVIDER_UNAVAILABLE");
        } catch (Exception unavailable) {
            // Never include request, response, OTP, document contents or remote exception text.
            throw failure("OPENING_PROVIDER_UNAVAILABLE");
        } finally {
            if (!pending.isDone()) pending.cancel(true);
        }
    }

    private static HttpClient secureClient(OpeningProviderSettings settings, SslBundles bundles) {
        SslBundle bundle = bundles.getBundle(settings.sslBundle());
        try {
            KeyStore store = bundle.getStores().getKeyStore();
            boolean hasKey = false;
            if (store != null) {
                java.util.Enumeration<String> aliases = store.aliases();
                while (aliases.hasMoreElements()) hasKey |= store.isKeyEntry(aliases.nextElement());
            }
            if (!hasKey || bundle.getStores().getTrustStore() == null)
                throw new IllegalStateException("OPENING_PROVIDER_REQUIRES_MTLS_KEY_AND_TRUST");
        } catch (java.security.KeyStoreException invalid) {
            throw new IllegalStateException("OPENING_PROVIDER_TLS_CONFIGURATION_INVALID");
        }
        SSLParameters parameters = new SSLParameters();
        parameters.setEndpointIdentificationAlgorithm("HTTPS");
        HybridTls.configure(parameters);
        return HttpClient.newBuilder().sslContext(bundle.createSslContext()).sslParameters(parameters)
                .followRedirects(HttpClient.Redirect.NEVER).connectTimeout(settings.timeout()).build();
    }

    private static OpeningException failure(String code) {
        return new OpeningException(HttpStatus.SERVICE_UNAVAILABLE, code);
    }

    /** Cancels the subscription before an untrusted response can grow beyond the configured cap. */
    private static final class LimitedBodySubscriber implements HttpResponse.BodySubscriber<byte[]> {
        private final int maximum;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        private final CompletableFuture<byte[]> body = new CompletableFuture<>();
        private Flow.Subscription subscription;
        LimitedBodySubscriber(int maximum) { this.maximum = maximum; }
        @Override public CompletionStage<byte[]> getBody() { return body; }
        @Override public void onSubscribe(Flow.Subscription subscription) {
            this.subscription = subscription;
            subscription.request(1);
        }
        @Override public void onNext(List<ByteBuffer> buffers) {
            for (ByteBuffer buffer : buffers) {
                if ((long) bytes.size() + buffer.remaining() > maximum) {
                    subscription.cancel();
                    body.completeExceptionally(new IllegalStateException("OPENING_PROVIDER_RESPONSE_TOO_LARGE"));
                    return;
                }
                byte[] part = new byte[buffer.remaining()];
                buffer.get(part);
                bytes.writeBytes(part);
            }
            subscription.request(1);
        }
        @Override public void onError(Throwable failure) { body.completeExceptionally(failure); }
        @Override public void onComplete() { body.complete(bytes.toByteArray()); }
    }
}
