package pro.surpin.data.arrowflight.trino.client;

import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.OptionalDouble;
import java.util.OptionalLong;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Checks the Flight statistics wire contract. */
@Tag("unit")
class FlightTableStatisticsTest {
    /** Distinguishes unknown values from zero counts. */
    @Test
    void distinguishesUnknownFromZero() throws IOException {
        var stats = parse("""
                {"rows":0,"columns":{"key":{
                    "min":null,"max":null,"nulls":-1,"bytes":0,"ndv":null,"separableGroups":0
                }}}
                """);
        var key = stats.columns().get("key");
        assertEquals(OptionalLong.of(0), stats.rows());
        assertEquals(OptionalDouble.empty(), key.min());
        assertEquals(OptionalDouble.empty(), key.max());
        assertEquals(OptionalLong.empty(), key.nulls());
        assertEquals(OptionalLong.of(0), key.bytes());
        assertEquals(OptionalLong.empty(), key.ndv());
        assertEquals(OptionalLong.empty(), key.separableGroups());
        assertEquals(OptionalLong.empty(), parse("{}").rows());
    }

    /** Keeps approximate bounds separate from exact counts and separation metadata. */
    @Test
    void parsesKnownStatistics() throws IOException {
        var stats = parse("""
                {"rows":9007199254740993,"columns":{"key":{
                    "min":9007199254740992.0,"max":9007199254740992.0,
                    "nulls":0,"bytes":128,"ndv":3,"separableGroups":1
                }}}
                """);
        var key = stats.columns().get("key");
        assertEquals(OptionalLong.of(9007199254740993L), stats.rows());
        assertEquals(OptionalDouble.of(9007199254740992.0), key.min());
        assertEquals(key.min(), key.max());
        assertEquals(OptionalLong.of(0), key.nulls());
        assertEquals(OptionalLong.of(128), key.bytes());
        assertEquals(OptionalLong.of(3), key.ndv());
        assertEquals(OptionalLong.of(1), key.separableGroups());
    }

    /** Rejects invalid values and malformed response bodies. */
    @Test
    void rejectsInvalidStatistics() {
        assertThrows(IOException.class, () -> parse("{"));
        assertThrows(IOException.class, () -> parse("{} {}"));
        assertThrows(IOException.class, () -> parse("{\"rows\":\"0\"}"));
        assertThrows(IOException.class, () -> parse("{\"rows\":9223372036854775808}"));
        assertThrows(IOException.class, () -> parse("{\"columns\":[]}"));
        assertThrows(IOException.class, () -> parse("{\"columns\":{\"key\":{\"nulls\":-2}}}"));
        assertThrows(IOException.class, () -> parse("{\"columns\":{\"key\":{\"min\":2,\"max\":1}}}"));
    }

    /**
     * Parses a UTF-8 statistics fixture.
     *
     * @param json response fixture
     * @return parsed statistics
     * @throws IOException if the fixture is invalid
     */
    private static FlightTableStatistics parse(String json) throws IOException {
        return FlightTableStatistics.parse(json.getBytes(StandardCharsets.UTF_8));
    }
}
