package com.example.ems.messages;

import java.math.BigDecimal;
import org.bson.BsonBinaryWriter;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonString;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import org.bson.types.Decimal128;

/**
 * EMS requests, sent by clients to the EMS.
 *
 * <p>Key: {@code {gateway}.{account}.{symbol}.{event}.{parentOrderId}.{orderId}}
 *
 * <p>Strictly Confidential.
 *
 * @author Paul Scruby
 */
public final class Requests {

    private Requests() {}

    public sealed interface Request {

        String key();

        byte[] serialize();
    }

    public enum TimeInForce {
        UNDEFINED,
        MARKET,
        IOC,
        FOK,
        GTC,
        GTX,  // post-only, cancelled with WOULD_AGGRESS if it would aggress
    }

    public static final class OrderFlags {
        public static final int UNDEFINED   = 0x00000000;
        public static final int UNLEVERAGED = 0x00000001;  // flag that can be passed through to exchange
        public static final int REDUCE_ONLY = 0x00000002;  // flag that can be passed through to exchange
    }

    public record Send(
            int version,
            String gateway,
            String account,
            String symbol,
            String parentOrderId,  // optional parent order id of the tactic or null ("none" in the key)
            String orderId,
            BigDecimal price,  // null for market orders
            BigDecimal size,  // signed: positive is a bid, negative is an ask
            TimeInForce tif,
            int flags) implements Request {

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "send", parentOrderId != null ? parentOrderId : "none", orderId);
        }

        @Override
        public byte[] serialize() {
            var document = new BsonDocument()
                    .append("version", new BsonInt32(version));

            if (tif != TimeInForce.MARKET) {
                document.append("price", new BsonDecimal128(new Decimal128(price)));
            }

            return bytes(document
                    .append("size", new BsonDecimal128(new Decimal128(size)))
                    .append("tif", new BsonInt32(tif.ordinal()))
                    .append("flags", new BsonInt32(flags)));
        }

        static Send deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new Send(version, k[0], k[1], k[2], "none".equals(k[4]) ? null : k[4], k[5],
                        p.containsKey("price") ? p.getDecimal128("price").getValue().bigDecimalValue() : null,
                        p.getDecimal128("size").getValue().bigDecimalValue(),
                        TimeInForce.values()[p.getInt32("tif").getValue()],
                        p.getInt32("flags").getValue());
                default -> throw new IllegalArgumentException("unsupported Send version: " + version);
            };
        }
    }

    public record Replace(
            int version,
            String gateway,
            String account,
            String symbol,
            String parentOrderId,  // optional parent order id of the tactic or null ("none" in the key)
            String newId,
            String oldId,
            BigDecimal price,
            BigDecimal size,  // signed: positive is a bid, negative is an ask
            int flags) implements Request {

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "replace", parentOrderId != null ? parentOrderId : "none", newId);
        }

        @Override
        public byte[] serialize() {
            return bytes(new BsonDocument()
                    .append("version", new BsonInt32(version))
                    .append("oldId", new BsonString(oldId))
                    .append("price", new BsonDecimal128(new Decimal128(price)))
                    .append("size", new BsonDecimal128(new Decimal128(size)))
                    .append("flags", new BsonInt32(flags)));
        }

        static Replace deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new Replace(version, k[0], k[1], k[2], "none".equals(k[4]) ? null : k[4], k[5],
                        p.getString("oldId").getValue(),
                        p.getDecimal128("price").getValue().bigDecimalValue(),
                        p.getDecimal128("size").getValue().bigDecimalValue(),
                        p.getInt32("flags").getValue());
                default -> throw new IllegalArgumentException("unsupported Replace version: " + version);
            };
        }
    }

    public record Cancel(
            int version,
            String gateway,
            String account,
            String symbol,
            String parentOrderId,  // optional parent order id of the tactic or null ("none" in the key)
            String orderId) implements Request {

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "cancel", parentOrderId != null ? parentOrderId : "none", orderId);
        }

        @Override
        public byte[] serialize() {
            return bytes(new BsonDocument()
                    .append("version", new BsonInt32(version)));
        }

        static Cancel deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new Cancel(version, k[0], k[1], k[2], "none".equals(k[4]) ? null : k[4], k[5]);
                default -> throw new IllegalArgumentException("unsupported Cancel version: " + version);
            };
        }
    }

    public static Request deserialize(String key, byte[] payload) {
        var k = key.split("\\.");
        var p = new RawBsonDocument(payload);

        return switch (k[3]) {
            case "send"    -> Send.deserialize(k, p);
            case "replace" -> Replace.deserialize(k, p);
            case "cancel"  -> Cancel.deserialize(k, p);
            default -> throw new IllegalArgumentException("unknown request: " + key);
        };
    }

    private static byte[] bytes(BsonDocument document) {
        var buffer = new BasicOutputBuffer();
        new BsonDocumentCodec().encode(new BsonBinaryWriter(buffer), document, EncoderContext.builder().build());
        return buffer.toByteArray();
    }
}
