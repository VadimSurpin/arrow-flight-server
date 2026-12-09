package pro.surpin.data.arrowflight.server.services;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import pro.surpin.data.arrowflight.server.model.HandleState;
import pro.surpin.data.arrowflight.server.model.HandleState.PaimonRead;

import static org.junit.jupiter.api.Assertions.assertEquals;

/** Verifies the authenticated endpoint state for Paimon scans. */
@Tag("unit")
class EndpointTicketCodecTest {
    private final EndpointTicketCodec codec = new EndpointTicketCodec(new byte[32]);

    /** Preserves the original SQL and pinned source in a signed ticket. */
    @Test
    void roundTripsPaimonSnapshot() {
        PaimonRead read = new PaimonRead("SELECT id FROM arrowflight_paimon_input",
                "hdfs://namenode:8020/warehouse/demo.db/orders", 2L, "{}");
        HandleState state = new HandleState("SELECT id FROM demo.orders", null, null, 0L, false, read);

        assertEquals(state, codec.decode(codec.encode(state)));
    }

    /** Preserves an empty scan even if a snapshot later appears. */
    @Test
    void roundTripsEmptyPaimonScan() {
        PaimonRead read = new PaimonRead("SELECT count(*) FROM arrowflight_paimon_input", null, -1L, "{}");
        HandleState state = new HandleState("SELECT count(*) FROM demo.orders", null, null, 0L, false, read);

        assertEquals(state, codec.decode(codec.encode(state)));
    }

    /** Preserves the format of a file-based endpoint. */
    @Test
    void roundTripsFileScan() {
        HandleState state = HandleState.forServerFiles("SELECT id FROM demo.orders",
                new String[]{"demo/orders/one.parquet"}, "grpc://node:32010", 50L);

        assertEquals(state, codec.decode(codec.encode(state)));
    }
}
