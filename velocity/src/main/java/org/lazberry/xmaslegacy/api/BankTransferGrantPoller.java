package org.lazberry.xmaslegacy.api;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;
import lombok.extern.slf4j.Slf4j;
import org.lazberry.xmaslegacy.framework.Initiator;
import org.lazberry.xmaslegacy.framework.annotation.Components;
import org.lazberry.xmaslegacy.framework.annotation.ConfigValue;
import org.lazberry.xmaslegacy.framework.annotation.Inject;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

@Slf4j
@Components
public final class BankTransferGrantPoller implements Initiator {
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(15);

    private final ProductProxySignal signal;
    private final boolean enabled;
    private final String apiUrl;
    private final String internalKey;
    private final int pollSeconds;
    private final AtomicBoolean polling = new AtomicBoolean();
    private HttpClient client;
    private ScheduledExecutorService executor;

    @Inject
    public BankTransferGrantPoller(ProductProxySignal signal,
                                   @ConfigValue(path = "bank-transfer-bridge.enabled") Boolean enabled,
                                   @ConfigValue(path = "bank-transfer-bridge.api-url") String apiUrl,
                                   @ConfigValue(path = "bank-transfer-bridge.internal-key") String internalKey,
                                   @ConfigValue(path = "bank-transfer-bridge.poll-seconds") Integer pollSeconds) {
        this.signal = signal;
        this.enabled = Boolean.TRUE.equals(enabled);
        this.apiUrl = apiUrl == null ? "" : apiUrl.replaceAll("/+$", "");
        this.internalKey = internalKey == null ? "" : internalKey.trim();
        this.pollSeconds = Math.max(5, Math.min(pollSeconds == null ? 15 : pollSeconds, 300));
    }

    @Override
    public void init() {
        if (!enabled) {
            log.info("Bank-transfer bridge is disabled in config.yml.");
            return;
        }
        URI base;
        try {
            base = URI.create(apiUrl);
        } catch (IllegalArgumentException e) {
            log.error("Bank-transfer bridge is disabled: invalid API URL.");
            return;
        }
        if (!"https".equalsIgnoreCase(base.getScheme()) || base.getHost() == null
                || (base.getRawPath() != null && !base.getRawPath().isEmpty() && !"/".equals(base.getRawPath()))
                || base.getRawUserInfo() != null || base.getRawQuery() != null || base.getRawFragment() != null
                || internalKey.isBlank()) {
            log.error("Bank-transfer bridge requires an HTTPS API URL and an internal API key.");
            return;
        }

        client = HttpClient.newBuilder()
                .connectTimeout(Duration.ofSeconds(5))
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
        executor = Executors.newSingleThreadScheduledExecutor(task -> {
            Thread thread = new Thread(task, "xmaslegacy-bank-transfer-bridge");
            thread.setDaemon(true);
            return thread;
        });
        executor.scheduleWithFixedDelay(this::pollSafely, 0, pollSeconds, TimeUnit.SECONDS);
        log.info("Bank-transfer bridge polling every {} seconds.", pollSeconds);
    }

    @Override
    public void close() {
        if (executor != null) executor.shutdownNow();
    }

    static ProductType supportedProduct(String productId) {
        return "starter_pack".equals(productId) ? ProductType.STARTER_PACK : null;
    }

    private void pollSafely() {
        if (!polling.compareAndSet(false, true)) return;
        try {
            poll();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            log.error("Bank-transfer bridge poll failed.", e);
        } finally {
            polling.set(false);
        }
    }

    private void poll() throws IOException, InterruptedException {
        JsonObject response = send(HttpRequest.newBuilder(apiUri("/api/internal/bank-transfer/grants/pending?limit=50"))
                .timeout(REQUEST_TIMEOUT)
                .header("X-Internal-Key", internalKey)
                .header("Accept", "application/json")
                .GET()
                .build());
        JsonArray grants = response.getAsJsonArray("grants");
        if (grants == null) throw new IOException("Grant queue response has no grants array.");

        for (JsonElement element : grants) {
            try {
                processGrant(element.getAsJsonObject());
            } catch (InterruptedException e) {
                throw e;
            } catch (Exception e) {
                log.error("Bank-transfer grant could not be processed.", e);
            }
        }
    }

    private void processGrant(JsonObject grant)
            throws IOException, InterruptedException, ExecutionException, TimeoutException {
        String eventId = UUID.fromString(grant.get("eventId").getAsString()).toString();
        UUID receiver = UUID.fromString(grant.get("uuid").getAsString());
        String productId = grant.get("product").getAsString();
        ProductType product = supportedProduct(productId);
        if (product == null) {
            log.error("Bank-transfer event {} references unsupported product '{}'; leaving it queued.", eventId, productId);
            return;
        }

        var purchase = signal.transmitBankTransferGrant(receiver, product, eventId)
                .get(REQUEST_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        JsonObject body = new JsonObject();
        body.addProperty("purchaseId", purchase.getId());
        JsonObject ack = send(HttpRequest.newBuilder(apiUri(
                        "/api/internal/bank-transfer/grants/" + eventId + "/ack"))
                .timeout(REQUEST_TIMEOUT)
                .header("X-Internal-Key", internalKey)
                .header("Content-Type", "application/json")
                .header("Accept", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body.toString(), StandardCharsets.UTF_8))
                .build());
        if (!ack.has("success") || !ack.get("success").getAsBoolean()) {
            throw new IOException("API did not acknowledge the native purchase.");
        }
    }

    private JsonObject send(HttpRequest request) throws IOException, InterruptedException {
        HttpResponse<String> response = client.send(request, HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        if (response.statusCode() < 200 || response.statusCode() >= 300) {
            throw new IOException("API returned HTTP " + response.statusCode() + ".");
        }
        JsonObject json;
        try {
            json = JsonParser.parseString(response.body()).getAsJsonObject();
        } catch (RuntimeException e) {
            throw new IOException("API returned invalid JSON.", e);
        }
        if (!json.has("success") || !json.get("success").getAsBoolean()) {
            throw new IOException("API rejected the bridge request.");
        }
        return json;
    }

    private URI apiUri(String path) {
        return URI.create(apiUrl + path);
    }
}
