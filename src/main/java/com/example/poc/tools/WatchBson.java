package com.example.poc.tools;

import io.nats.client.Nats;
import io.nats.client.Options;
import io.nats.client.api.KeyValueEntry;
import io.nats.client.api.KeyValueWatcher;
import java.util.concurrent.Callable;
import org.bson.RawBsonDocument;
import org.bson.json.JsonWriterSettings;
import picocli.CommandLine;
import picocli.CommandLine.Command;
import picocli.CommandLine.Option;
import picocli.CommandLine.Parameters;

/**
 * Watches a NATS KV bucket and prints each key with its BSON value as JSON: first the current
 * value of every key that matches the filter, then live changes.
 *
 * <p>It knows nothing about the message classes, so it works on any bucket of BSON values. Enums
 * and flags are printed as the numbers sent on the wire.
 *
 * <p>Strictly Confidential.
 *
 * @author Paul Scruby
 */
@Command(name = "watch_bson", mixinStandardHelpOptions = true,
        description = "Prints the keys and BSON values in a NATS KV bucket as JSON, then live changes.")
public final class WatchBson implements Callable<Integer>, KeyValueWatcher {

    // Prints a Decimal128 as a plain number, rather than as {"$numberDecimal": "100"}.
    private static final JsonWriterSettings JSON = JsonWriterSettings.builder()
            .decimal128Converter((value, writer) -> writer.writeRaw(value.toString()))
            .build();

    @Parameters(index = "0", description = "KV bucket, e.g. ems-responses")
    private String bucket;

    @Parameters(index = "1", description = "key filter, e.g. test_gateway.test_account.>")
    private String filter;

    @Option(names = "--url", defaultValue = Options.DEFAULT_URL, description = "NATS URL (default: ${DEFAULT-VALUE})")
    private String url;

    public static void main(String[] args) {
        System.exit(new CommandLine(new WatchBson()).execute(args));
        return;
    }

    @Override
    public Integer call() throws Exception {
        var nc = Nats.connect(new Options.Builder().server(url).connectionName("watch_bson").build());
        nc.keyValue(bucket).watch(filter, this);
        Thread.currentThread().join();  // wait forever
        return 0;
    }

    @Override
    public void watch(KeyValueEntry entry) {
        try {
            var value = entry.getValue();

            // A deleted or purged key has no value.
            System.out.printf("%s %s%n", entry.getKey(),
                    value != null ? new RawBsonDocument(value).toJson(JSON) : entry.getOperation());
        } catch (Exception e) {
            System.out.printf("%s is not valid BSON: %s%n", entry.getKey(), e);
        }

        return;
    }

    @Override
    public void endOfData() {
        return;
    }
}
