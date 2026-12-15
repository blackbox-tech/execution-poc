package com.example.poc.testapps;

import com.example.ems.messages.Requests.Cancel;
import com.example.ems.messages.Requests.OrderFlags;
import com.example.ems.messages.Requests.Replace;
import com.example.ems.messages.Requests.Request;
import com.example.ems.messages.Requests.Send;
import com.example.ems.messages.Requests.TimeInForce;
import com.example.ems.messages.Responses;
import com.example.ems.messages.Responses.OrderStatus;
import io.nats.client.JetStreamApiException;
import io.nats.client.KeyValue;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.api.KeyValueEntry;
import io.nats.client.api.KeyValueWatchOption;
import io.nats.client.api.KeyValueWatcher;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.util.List;
import java.util.Random;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * TestEMSServer and TestEMSClient demonstrate how the EMS messages can use NATS as a transport
 * layer: requests and responses are written to NATS JetStream KV buckets with their key() as
 * the KV key and their serialize() BSON as the value, and read back with a KV watch and
 * deserialize(key, value).
 *
 * <p>A test EMS client that sends a random order request every {@code INTERVAL} and logs each
 * request it sends and each response it receives. It tracks its open orders from their status
 * (ACK opens an order, and REJECTED, CANCELLED, REPLACED or FILLED ends it), so it can also
 * replace and cancel them.
 *
 * <p>Start {@code test_ems_server} first: it creates the buckets.
 *
 * <p>Strictly Confidential.
 *
 * @author Paul Scruby
 */
public final class TestEMSClient implements KeyValueWatcher {

    private static final String NATS_URL = "nats://localhost:4222";
    private static final String REQUESTS_BUCKET = "ems-requests";
    private static final String RESPONSES_BUCKET = "ems-responses";
    private static final String GATEWAY = "test_gateway";
    private static final String ACCOUNT = "test_account";
    private static final String SYMBOL = "EXAMPLEG7";
    private static final Duration INTERVAL = Duration.ofSeconds(1);

    private final KeyValue requests;
    private final Set<String> open = ConcurrentHashMap.newKeySet();  // updated on the NATS thread, read on main
    private final Random random = new Random();
    private volatile boolean running = true;

    private TestEMSClient(KeyValue requests) {
        this.requests = requests;
    }

    public static void main(String[] args) throws Exception {
        var nc = Nats.connect(new Options.Builder().server(NATS_URL).connectionName("test_ems_client").build());
        var client = new TestEMSClient(nc.keyValue(REQUESTS_BUCKET));
        var filter = String.join(".", GATEWAY, ACCOUNT, ">");

        nc.keyValue(RESPONSES_BUCKET).watch(filter, client,
                KeyValueWatchOption.UPDATES_ONLY, KeyValueWatchOption.IGNORE_DELETE);
        System.out.printf("Connected to %s, watching '%s' in '%s'. Ctrl-C to stop.%n",
                nc.getConnectedUrl(), filter, RESPONSES_BUCKET);

        // On SIGINT or SIGTERM, the shutdown hook stops the loop and waits for main to finish.
        var main = Thread.currentThread();
        Runtime.getRuntime().addShutdownHook(new Thread(() -> client.stop(main)));

        while (client.running) {
            client.sendRandom();
            Thread.sleep(INTERVAL);
        }

        nc.close();
        System.out.println("test_ems_client stopped");
        return;
    }

    private void stop(Thread main) {
        running = false;

        try {
            main.join();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }

        return;
    }

    private void sendRandom() throws IOException, JetStreamApiException {
        var ids = List.copyOf(open);
        var price = BigDecimal.valueOf(95 + random.nextInt(10));
        var size = BigDecimal.valueOf(random.nextInt(-5, 6));
        Request request;

        if (!ids.isEmpty() && random.nextInt(3) == 0) {
            var oldId = ids.get(random.nextInt(ids.size()));

            if (random.nextBoolean()) {
                request = new Cancel(1, GATEWAY, ACCOUNT, SYMBOL, null, oldId);
            } else {
                request = new Replace(1, GATEWAY, ACCOUNT, SYMBOL, null, UUID.randomUUID().toString(), oldId, price, size, OrderFlags.UNDEFINED);
            }
        } else {
            var tif = TimeInForce.values()[random.nextInt(TimeInForce.values().length)];
            request = new Send(1, GATEWAY, ACCOUNT, SYMBOL, null, UUID.randomUUID().toString(),
                    tif != TimeInForce.MARKET ? price : null, size, tif, OrderFlags.UNDEFINED);
        }

        requests.put(request.key(), request.serialize());
        System.out.printf("-> %s%n", request);
        return;
    }

    @Override
    public void watch(KeyValueEntry entry) {
        try {
            var response = Responses.deserialize(entry.getKey(), entry.getValue());
            System.out.printf("<- %s%n", response);

            if (response instanceof OrderStatus status) {
                switch (status.state()) {
                    case ACK -> open.add(status.orderId());
                    case REJECTED, CANCELLED, REPLACED, FILLED -> open.remove(status.orderId());
                    default -> {}
                }
            }
        } catch (Exception e) {
            System.out.printf("failed to process %s: %s%n", entry.getKey(), e);
        }

        return;
    }

    @Override
    public void endOfData() {
        return;
    }
}
