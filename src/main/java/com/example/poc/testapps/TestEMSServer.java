package com.example.poc.testapps;

import com.example.ems.messages.Requests;
import com.example.ems.messages.Requests.Cancel;
import com.example.ems.messages.Requests.Replace;
import com.example.ems.messages.Requests.Send;
import com.example.ems.messages.Responses.ErrorCode;
import com.example.ems.messages.Responses.GatewayStatus;
import com.example.ems.messages.Responses.Match;
import com.example.ems.messages.Responses.MatchFlags;
import com.example.ems.messages.Responses.OrderState;
import com.example.ems.messages.Responses.OrderStatus;
import com.example.ems.messages.Responses.Response;
import io.nats.client.Connection;
import io.nats.client.JetStreamApiException;
import io.nats.client.KeyValue;
import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.api.KeyValueConfiguration;
import io.nats.client.api.KeyValueEntry;
import io.nats.client.api.KeyValueWatchOption;
import io.nats.client.api.KeyValueWatcher;
import io.nats.client.api.StorageType;
import java.io.IOException;
import java.math.BigDecimal;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

/**
 * TestEMSServer and TestEMSClient demonstrate how the EMS messages can use NATS as a transport
 * layer: requests and responses are written to NATS JetStream KV buckets with their key() as
 * the KV key and their serialize() BSON as the value, and read back with a KV watch and
 * deserialize(key, value).
 *
 * <p>A test EMS that simulates an exchange gateway. It watches the requests bucket and writes
 * order statuses and matches with pre-determined logic, depending on each order's size and tif. Orders for
 * {@code SYMBOL} on {@code ACCOUNT} are processed, anything else is rejected.
 *
 * <p>Only requests sent while the server is running are processed: old requests in the bucket
 * are ignored on startup, and orders still open from a previous run stay open.
 *
 * <p>Strictly Confidential.
 *
 * @author Paul Scruby
 */
public final class TestEMSServer implements KeyValueWatcher {

    private static final String NATS_URL = "nats://localhost:4222";
    private static final String REQUESTS_BUCKET = "ems-requests";
    private static final String RESPONSES_BUCKET = "ems-responses";
    private static final Duration BUCKET_TTL = Duration.ofDays(1);
    private static final String GATEWAY = "test_gateway";
    private static final String ACCOUNT = "test_account";
    private static final String SYMBOL = "EXAMPLEG7";
    private static final BigDecimal MARKET_PRICE = new BigDecimal("100");  // fill price for market orders

    private final KeyValue responses;
    private final Map<String, OrderStatus> open = new HashMap<>();  // latest status of live orders by orderId

    private TestEMSServer(KeyValue responses) {
        this.responses = responses;
    }

    public static void main(String[] args) throws Exception {
        var nc = Nats.connect(new Options.Builder().server(NATS_URL).connectionName("test_ems_server").build());
        var requests = createOrUpdateBucket(nc, REQUESTS_BUCKET);
        var server = new TestEMSServer(createOrUpdateBucket(nc, RESPONSES_BUCKET));
        server.publish(new GatewayStatus(1, GATEWAY, ACCOUNT, SYMBOL, true));

        // Callbacks arrive on a single NATS dispatcher thread, so open needs no locking.
        requests.watch(GATEWAY + ".>", server, KeyValueWatchOption.UPDATES_ONLY, KeyValueWatchOption.IGNORE_DELETE);
        System.out.printf("Connected to %s, watching '%s.>' in '%s'. Ctrl-C to stop.%n",
                nc.getConnectedUrl(), GATEWAY, REQUESTS_BUCKET);

        // Java has no signal handler like Go's signal.Notify: a shutdown hook runs on SIGINT or SIGTERM.
        Runtime.getRuntime().addShutdownHook(new Thread(() -> server.stop(nc)));
        Thread.currentThread().join();  // wait forever
        return;
    }

    private void stop(Connection nc) {
        try {
            publish(new GatewayStatus(1, GATEWAY, ACCOUNT, SYMBOL, false));
            nc.close();
        } catch (Exception e) {
            System.out.printf("failed to stop cleanly: %s%n", e);
        }

        System.out.println("test_ems_server stopped");
        return;
    }

    private static KeyValue createOrUpdateBucket(Connection nc, String name)
            throws IOException, JetStreamApiException {
        var kvm = nc.keyValueManagement();
        var config = KeyValueConfiguration.builder()
                .name(name)
                .ttl(BUCKET_TTL)
                .storageType(StorageType.File)
                .build();

        if (kvm.getBucketNames().contains(name)) {
            kvm.update(config);
        } else {
            kvm.create(config);
        }

        return nc.keyValue(name);
    }

    @Override
    public void watch(KeyValueEntry entry) {
        try {
            var request = Requests.deserialize(entry.getKey(), entry.getValue());
            System.out.printf("<- %s%n", request);

            switch (request) {
                case Send send -> onSend(send);
                case Replace replace -> onReplace(replace);
                case Cancel cancel -> onCancel(cancel);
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

    private void onSend(Send send) throws IOException, JetStreamApiException {
        var id = send.orderId();
        var size = send.size();
        var price = send.price() != null ? send.price() : MARKET_PRICE;
        var half = size.divide(BigDecimal.TWO);
        var now = Instant.now();
        var order = new OrderStatus(1, send.gateway(), send.account(), send.symbol(), send.parentOrderId(), id,
                null, null, OrderState.PENDING, send.price(), size, send.tif(), send.flags(), null);
        publish(order);

        if (!order.account().equals(ACCOUNT)) {
            publish(with(order, OrderState.REJECTED, null, ErrorCode.INVALID_ACCOUNT));
        } else if (!order.symbol().equals(SYMBOL)) {
            publish(with(order, OrderState.REJECTED, null, ErrorCode.INVALID_SYMBOL));
        } else if (size.signum() > 0) {
            switch (send.tif()) {
                case IOC -> {  // miss
                    publish(with(order, OrderState.ACK, now, null));
                    publish(with(order, OrderState.CANCELLED, now, null));
                }
                case FOK -> {  // miss
                    publish(with(order, OrderState.ACK, now, null));
                    publish(with(order, OrderState.CANCELLED, now, ErrorCode.NOT_FILLED));
                }
                case GTX -> {  // would aggress
                    publish(with(order, OrderState.ACK, now, null));
                    publish(with(order, OrderState.CANCELLED, now, ErrorCode.WOULD_AGGRESS));
                }
                case UNDEFINED -> {
                    publish(with(order, OrderState.REJECTED, null, ErrorCode.INVALID_TIF));
                }
                default -> {  // fill all
                    publish(with(order, OrderState.ACK, now, null));
                    publish(match(order, price, size, now));
                    publish(with(order, OrderState.FILLED, now, null));
                }
            }
        } else if (size.signum() < 0) {
            switch (send.tif()) {
                case IOC -> {  // fill half, the rest is cancelled
                    publish(with(order, OrderState.ACK, now, null));
                    publish(match(order, price, half, now));
                    publish(with(order, OrderState.CANCELLED, now, null));
                }
                case FOK -> {  // fill all
                    publish(with(order, OrderState.ACK, now, null));
                    publish(match(order, price, size, now));
                    publish(with(order, OrderState.FILLED, now, null));
                }
                case GTC -> {  // fill half, the rest stays live
                    open.put(id, publish(with(order, OrderState.ACK, now, null)));
                    publish(match(order, price, half, now));
                }
                case GTX -> {  // rests in the book
                    open.put(id, publish(with(order, OrderState.ACK, now, null)));
                }
                default -> {
                    publish(with(order, OrderState.REJECTED, null, ErrorCode.INVALID_TIF));
                }
            }
        } else {
            publish(with(order, OrderState.REJECTED, null, ErrorCode.INVALID_SIZE));
        }

        return;
    }

    private void onReplace(Replace replace) throws IOException, JetStreamApiException {
        var old = open.get(replace.oldId());
        var now = Instant.now();
        var order = new OrderStatus(1, replace.gateway(), replace.account(), replace.symbol(), replace.parentOrderId(),
                replace.newId(), null, null, OrderState.PENDING, replace.price(), replace.size(),
                old != null ? old.tif() : null, replace.flags(), null);
        publish(order);

        if (replace.size().signum() == 0) {
            requestFailed(OrderState.REPLACE_FAILED, replace.gateway(), replace.account(), replace.symbol(), replace.parentOrderId(), replace.oldId(), ErrorCode.INVALID_SIZE);
            publish(with(order, OrderState.REJECTED, null, ErrorCode.INVALID_SIZE));
        } else if (old != null) {
            open.remove(old.orderId());
            publish(with(old, OrderState.REPLACE_PENDING, old.exchTime(), null));
            publish(with(old, OrderState.REPLACED, now, null));
            open.put(order.orderId(), publish(with(order, OrderState.ACK, now, null)));
        } else {
            requestFailed(OrderState.REPLACE_FAILED, replace.gateway(), replace.account(), replace.symbol(), replace.parentOrderId(), replace.oldId(), ErrorCode.ORDER_NOT_FOUND);
            publish(with(order, OrderState.REJECTED, null, ErrorCode.ORDER_NOT_FOUND));
        }

        return;
    }

    private void onCancel(Cancel cancel) throws IOException, JetStreamApiException {
        var live = open.remove(cancel.orderId());

        if (live != null) {
            publish(with(live, OrderState.CANCEL_PENDING, live.exchTime(), null));
            publish(with(live, OrderState.CANCELLED, Instant.now(), null));
        } else {
            requestFailed(OrderState.CANCEL_FAILED, cancel.gateway(), cancel.account(), cancel.symbol(), cancel.parentOrderId(), cancel.orderId(), ErrorCode.ORDER_NOT_FOUND);
        }

        return;
    }

    // A live order stays live with CANCEL_FAILED or REPLACE_FAILED. A finished order keeps its final
    // state, so only an order with no status in the bucket at all is reported, with no price, size or tif.
    private void requestFailed(OrderState state, String gateway, String account, String symbol, String parentOrderId,
            String orderId, ErrorCode error) throws IOException, JetStreamApiException {
        var live = open.get(orderId);
        var unknown = new OrderStatus(1, gateway, account, symbol, parentOrderId, orderId,
                null, null, state, null, null, null, 0, error);

        if (live != null) {
            open.put(orderId, publish(with(live, state, null, error)));
        } else if (responses.get(unknown.key()) == null) {
            publish(unknown);
        }

        return;
    }

    // The same order in a new state.
    private static OrderStatus with(OrderStatus order, OrderState state, Instant exchTime, ErrorCode error) {
        return new OrderStatus(1, order.gateway(), order.account(), order.symbol(), order.parentOrderId(), order.orderId(),
                exchTime, order.exchId(), state, order.price(), order.size(), order.tif(), order.flags(), error);
    }

    private static Match match(OrderStatus order, BigDecimal price, BigDecimal size, Instant now) {
        return new Match(1, order.gateway(), order.account(), order.symbol(), order.parentOrderId(), order.orderId(),
                UUID.randomUUID().toString(), now, null, price, size, MatchFlags.TAKER);
    }
    private <T extends Response> T publish(T response) throws IOException, JetStreamApiException {
        responses.put(response.key(), response.serialize());
        System.out.printf("-> %s%n", response);
        return response;
    }
}
