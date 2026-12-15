package com.example.ems.messages;

import com.example.ems.messages.Requests.TimeInForce;
import java.math.BigDecimal;
import java.time.Instant;
import org.bson.BsonBinaryWriter;
import org.bson.BsonBoolean;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.BsonString;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import org.bson.types.Decimal128;

/**
 * EMS responses, sent by an EMS service to clients.
 *
 * <p>Keys:
 * <ul>
 *   <li>order status: {@code {gateway}.{account}.{symbol}.orderStatus.{parentOrderId}.{orderId}}
 *   <li>match: {@code {gateway}.{account}.{symbol}.match.{parentOrderId}.{orderId}.{tradeId}}
 *   <li>gateway status: {@code {gateway}.{account}.{symbol}.gatewayStatus}
 *   <li>quota: {@code {gateway}.{account}.{symbol}.quota}
 * </ul>
 *
 * <p>Strictly Confidential.
 *
 * @author Paul Scruby
 */
public final class Responses {

    private Responses() {}

    public sealed interface Response {
        String key();
        byte[] serialize();
    }

    public enum ErrorCode {
        UNKNOWN,
        INVALID_GATEWAY,
        INVALID_ACCOUNT,
        INVALID_SYMBOL,
        INVALID_ID,
        INVALID_SIDE,
        INVALID_PRICE,
        INVALID_SIZE,
        INVALID_TIF,
        INVALID_REQUEST,
        INTERNAL_EXCHANGE_ERROR,
        PERMISSION_DENIED,
        UNABLE_TRY_AGAIN,
        TIMED_OUT,
        TOO_MANY_REQUESTS,   // quota breached
        REJECTED,            // general reject
        ORDER_NOT_FOUND,     // replace or cancel fail
        WOULD_AGGRESS,       // GTX would aggress, state CANCELLED
        NOT_FILLED,          // FOK could not fill completely, state CANCELLED
        ALREADY_REQUESTED,   // cancel or replace pending
        UNABLE_TO_REPLACE,   // can't replace (modify no longer available for this order)
        REDUCE_ONLY_FAILED,  // reduce only set on an order taking risk
    }

    public enum OrderState {
        PENDING,         // received by the EMS, not yet acknowledged by the exchange
        ACK,             // accepted and live on the exchange, possibly partially filled
        CANCEL_PENDING,
        REPLACE_PENDING,
        CANCEL_FAILED,   // cancel failed, the order is still live
        REPLACE_FAILED,  // replace failed, the order is still live
        REJECTED,        // final, order could not be created on the exchange
        CANCELLED,       // final, cancelled by the client or the exchange (e.g. IOC, FOK, GTX)
        REPLACED,        // final, replaced by the client
        FILLED,          // final, completely filled
    }

    public static final class MatchFlags {
        public static final int UNDEFINED = 0x00000000;
        public static final int TAKER     = 0x00000001;  // MAKER if bit not set
    }

    public record OrderStatus(
            int version,
            String gateway,
            String account,
            String symbol,
            String parentOrderId,  // optional parent order id or null ("none" in the key)
            String orderId,
            Instant exchTime,  // exchange timestamp in nanoseconds since epoch if available or null
            String exchId,  // exchange order id if available or null
            OrderState state,
            BigDecimal price,  // null for market orders, or if the order is unknown
            BigDecimal size,  // signed: positive is a bid, negative is an ask, null if the order is unknown
            TimeInForce tif,  // null if the order is unknown
            int flags,  // Requests.OrderFlags
            ErrorCode error) implements Response {  // null if no error

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "orderStatus", parentOrderId != null ? parentOrderId : "none", orderId);
        }

        @Override
        public byte[] serialize() {
            var document = new BsonDocument()
                    .append("version", new BsonInt32(version));

            if (exchTime != null) {
                document.append("exchTime", new BsonInt64(exchTime.getEpochSecond() * 1_000_000_000L + exchTime.getNano()));
            }

            if (exchId != null) {
                document.append("exchId", new BsonString(exchId));
            }

            document.append("state", new BsonInt32(state.ordinal()));

            if (price != null) {
                document.append("price", new BsonDecimal128(new Decimal128(price)));
            }

            if (size != null) {
                document.append("size", new BsonDecimal128(new Decimal128(size)));
            }

            if (tif != null) {
                document.append("tif", new BsonInt32(tif.ordinal()));
            }

            document.append("flags", new BsonInt32(flags));

            if (error != null) {
                document.append("error", new BsonInt32(error.ordinal()));
            }

            return bytes(document);
        }

        static OrderStatus deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new OrderStatus(version, k[0], k[1], k[2], "none".equals(k[4]) ? null : k[4], k[5],
                        p.containsKey("exchTime") ? Instant.ofEpochSecond(0, p.getInt64("exchTime").getValue()) : null,
                        p.containsKey("exchId") ? p.getString("exchId").getValue() : null,
                        OrderState.values()[p.getInt32("state").getValue()],
                        p.containsKey("price") ? p.getDecimal128("price").getValue().bigDecimalValue() : null,
                        p.containsKey("size") ? p.getDecimal128("size").getValue().bigDecimalValue() : null,
                        p.containsKey("tif") ? TimeInForce.values()[p.getInt32("tif").getValue()] : null,
                        p.getInt32("flags").getValue(),
                        p.containsKey("error") ? ErrorCode.values()[p.getInt32("error").getValue()] : null);
                default -> throw new IllegalArgumentException("unsupported OrderStatus version: " + version);
            };
        }
    }

    public record Match(
            int version,
            String gateway,
            String account,
            String symbol,
            String parentOrderId,  // optional parent order id or null ("none" in the key)
            String orderId,
            String tradeId,
            Instant exchTime,  // exchange timestamp in nanoseconds since epoch if available or null
            String exchId,  // exchange trade id if available or null
            BigDecimal price,
            BigDecimal size,  // signed: positive is bought, negative is sold
            int flags) implements Response {

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "match", parentOrderId != null ? parentOrderId : "none", orderId, tradeId);
        }

        @Override
        public byte[] serialize() {
            var document = new BsonDocument()
                    .append("version", new BsonInt32(version));

            if (exchTime != null) {
                document.append("exchTime", new BsonInt64(exchTime.getEpochSecond() * 1_000_000_000L + exchTime.getNano()));
            }

            if (exchId != null) {
                document.append("exchId", new BsonString(exchId));
            }

            return bytes(document
                    .append("price", new BsonDecimal128(new Decimal128(price)))
                    .append("size", new BsonDecimal128(new Decimal128(size)))
                    .append("flags", new BsonInt32(flags)));
        }

        static Match deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new Match(version, k[0], k[1], k[2], "none".equals(k[4]) ? null : k[4], k[5], k[6],
                        p.containsKey("exchTime") ? Instant.ofEpochSecond(0, p.getInt64("exchTime").getValue()) : null,
                        p.containsKey("exchId") ? p.getString("exchId").getValue() : null,
                        p.getDecimal128("price").getValue().bigDecimalValue(),
                        p.getDecimal128("size").getValue().bigDecimalValue(),
                        p.getInt32("flags").getValue());
                default -> throw new IllegalArgumentException("unsupported Match version: " + version);
            };
        }
    }

    public record GatewayStatus(
            int version,
            String gateway,
            String account,
            String symbol,
            boolean online) implements Response {

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "gatewayStatus");
        }

        @Override
        public byte[] serialize() {
            return bytes(new BsonDocument()
                    .append("version", new BsonInt32(version))
                    .append("online", BsonBoolean.valueOf(online)));
        }

        static GatewayStatus deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new GatewayStatus(version, k[0], k[1], k[2],
                        p.getBoolean("online").getValue());
                default -> throw new IllegalArgumentException("unsupported GatewayStatus version: " + version);
            };
        }
    }

    public record Quota(
            int version,
            String gateway,
            String account,
            String symbol,
            int limit) implements Response {

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "quota");
        }

        @Override
        public byte[] serialize() {
            return bytes(new BsonDocument()
                    .append("version", new BsonInt32(version))
                    .append("limit", new BsonInt32(limit)));
        }

        static Quota deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new Quota(version, k[0], k[1], k[2],
                        p.getInt32("limit").getValue());
                default -> throw new IllegalArgumentException("unsupported Quota version: " + version);
            };
        }
    }

    public static Response deserialize(String key, byte[] payload) {
        var k = key.split("\\.");
        var p = new RawBsonDocument(payload);

        return switch (k[3]) {
            case "orderStatus"   -> OrderStatus.deserialize(k, p);
            case "match"         -> Match.deserialize(k, p);
            case "gatewayStatus" -> GatewayStatus.deserialize(k, p);
            case "quota"         -> Quota.deserialize(k, p);
            default -> throw new IllegalArgumentException("unknown response: " + key);
        };
    }

    private static byte[] bytes(BsonDocument document) {
        var buffer = new BasicOutputBuffer();
        new BsonDocumentCodec().encode(new BsonBinaryWriter(buffer), document, EncoderContext.builder().build());
        return buffer.toByteArray();
    }
}
