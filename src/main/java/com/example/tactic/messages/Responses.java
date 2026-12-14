package com.example.tactic.messages;

import java.math.BigDecimal;
import java.time.Instant;
import org.bson.BsonBinaryWriter;
import org.bson.BsonDecimal128;
import org.bson.BsonDocument;
import org.bson.BsonInt32;
import org.bson.BsonInt64;
import org.bson.RawBsonDocument;
import org.bson.codecs.BsonDocumentCodec;
import org.bson.codecs.EncoderContext;
import org.bson.io.BasicOutputBuffer;
import org.bson.types.Decimal128;

/**
 * Tactic responses, sent by the tactic service to clients.
 *
 * <p>Key: {@code {gateway}.{account}.{symbol}.{event}.{parentOrderId}}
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

    public record Status(
            int version,
            String gateway,
            String account,
            String symbol,
            String parentOrderId,
            int tacticFlags,         // Requests.TacticFlags
            BigDecimal maxOpenSize,  // the maximum open order size at any given time (zero == cancelled parent order)
            BigDecimal beginPos,     // the starting position or null
            BigDecimal endPos,       // the target position or null
            Instant endTime,         // optional target end time or null
            BigDecimal currentPos,   // the current position of the parent order
            Instant lastMatch) implements Response {  // optional time of last match or null

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "status", parentOrderId);
        }

        @Override
        public byte[] serialize() {
            var document = new BsonDocument()
                    .append("version", new BsonInt32(version))
                    .append("tacticFlags", new BsonInt32(tacticFlags))
                    .append("maxOpenSize", new BsonDecimal128(new Decimal128(maxOpenSize)));

            if (beginPos != null) {
                document.append("beginPos", new BsonDecimal128(new Decimal128(beginPos)));
            }

            if (endPos != null) {
                document.append("endPos", new BsonDecimal128(new Decimal128(endPos)));
            }

            if (endTime != null) {
                document.append("endTime", new BsonInt64(endTime.getEpochSecond() * 1_000_000_000L + endTime.getNano()));
            }

            document.append("currentPos", new BsonDecimal128(new Decimal128(currentPos)));

            if (lastMatch != null) {
                document.append("lastMatch", new BsonInt64(lastMatch.getEpochSecond() * 1_000_000_000L + lastMatch.getNano()));
            }

            return bytes(document);
        }

        static Status deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new Status(version, k[0], k[1], k[2], k[4],
                        p.getInt32("tacticFlags").getValue(),
                        p.getDecimal128("maxOpenSize").getValue().bigDecimalValue(),
                        p.containsKey("beginPos") ? p.getDecimal128("beginPos").getValue().bigDecimalValue() : null,
                        p.containsKey("endPos") ? p.getDecimal128("endPos").getValue().bigDecimalValue() : null,
                        p.containsKey("endTime") ? Instant.ofEpochSecond(0, p.getInt64("endTime").getValue()) : null,
                        p.getDecimal128("currentPos").getValue().bigDecimalValue(),
                        p.containsKey("lastMatch") ? Instant.ofEpochSecond(0, p.getInt64("lastMatch").getValue()) : null);
                default -> throw new IllegalArgumentException("unsupported Status version: " + version);
            };
        }
    }

    public static Response deserialize(String key, byte[] payload) {
        var k = key.split("\\.");
        var p = new RawBsonDocument(payload);

        return switch (k[3]) {
            case "status" -> Status.deserialize(k, p);
            default -> throw new IllegalArgumentException("unknown response: " + key);
        };
    }

    private static byte[] bytes(BsonDocument document) {
        var buffer = new BasicOutputBuffer();
        new BsonDocumentCodec().encode(new BsonBinaryWriter(buffer), document, EncoderContext.builder().build());
        return buffer.toByteArray();
    }
}
