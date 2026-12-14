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
 * Tactic requests, sent by clients to the tactic service.
 *
 * <p>Key: {@code {gateway}.{account}.{symbol}.{event}.{parentOrderId}}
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

    public static final class TacticFlags {
        public static final int UNDEFINED     = 0x00000000;
        public static final int HIGH_PRIORITY = 0x00000001;
    }

    public record Update(
            int version,
            String gateway,
            String account,
            String symbol,
            String parentOrderId,
            int tacticFlags,         // TacticFlags
            BigDecimal maxOpenSize,  // the maximum open order size at any given time (zero == cancel parent order)
            BigDecimal newWin,       // trading window width for new orders in avg spreads
            BigDecimal cancelWin,    // trading window width to cancel orders in avg spreads
            BigDecimal beginPos,     // the starting position of this leg in its size unit or null if maxOpenSize == 0
            BigDecimal endPos,       // the target position of this leg in its size unit or null if maxOpenSize == 0
            Instant endTime,         // optional target end time or null
            int orderFlags) implements Request {  // EMS order flags to pass through to the strategy and gateway (ems Requests.OrderFlags)

        @Override
        public String key() {
            return String.join(".", gateway, account, symbol, "update", parentOrderId);
        }

        @Override
        public byte[] serialize() {
            var document = new BsonDocument()
                    .append("version", new BsonInt32(version))
                    .append("tacticFlags", new BsonInt32(tacticFlags))
                    .append("maxOpenSize", new BsonDecimal128(new Decimal128(maxOpenSize)))
                    .append("newWin", new BsonDecimal128(new Decimal128(newWin)))
                    .append("cancelWin", new BsonDecimal128(new Decimal128(cancelWin)));

            if (beginPos != null) {
                document.append("beginPos", new BsonDecimal128(new Decimal128(beginPos)));
            }

            if (endPos != null) {
                document.append("endPos", new BsonDecimal128(new Decimal128(endPos)));
            }

            if (endTime != null) {
                document.append("endTime", new BsonInt64(endTime.getEpochSecond() * 1_000_000_000L + endTime.getNano()));
            }

            return bytes(document
                    .append("orderFlags", new BsonInt32(orderFlags)));
        }

        static Update deserialize(String[] k, RawBsonDocument p) {
            var version = p.getInt32("version").getValue();

            return switch (version) {
                case 1 -> new Update(version, k[0], k[1], k[2], k[4],
                        p.getInt32("tacticFlags").getValue(),
                        p.getDecimal128("maxOpenSize").getValue().bigDecimalValue(),
                        p.getDecimal128("newWin").getValue().bigDecimalValue(),
                        p.getDecimal128("cancelWin").getValue().bigDecimalValue(),
                        p.containsKey("beginPos") ? p.getDecimal128("beginPos").getValue().bigDecimalValue() : null,
                        p.containsKey("endPos") ? p.getDecimal128("endPos").getValue().bigDecimalValue() : null,
                        p.containsKey("endTime") ? Instant.ofEpochSecond(0, p.getInt64("endTime").getValue()) : null,
                        p.getInt32("orderFlags").getValue());
                default -> throw new IllegalArgumentException("unsupported Update version: " + version);
            };
        }
    }

    public static Request deserialize(String key, byte[] payload) {
        var k = key.split("\\.");
        var p = new RawBsonDocument(payload);

        return switch (k[3]) {
            case "update" -> Update.deserialize(k, p);
            default -> throw new IllegalArgumentException("unknown request: " + key);
        };
    }

    private static byte[] bytes(BsonDocument document) {
        var buffer = new BasicOutputBuffer();
        new BsonDocumentCodec().encode(new BsonBinaryWriter(buffer), document, EncoderContext.builder().build());
        return buffer.toByteArray();
    }
}
