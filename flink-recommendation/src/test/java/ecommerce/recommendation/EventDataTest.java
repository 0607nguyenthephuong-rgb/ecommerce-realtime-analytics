package ecommerce.recommendation;

import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class EventDataTest {
    private static String json(String time, String extra) {
        return "{\"event_id\":\"e1\",\"event_time\":\"" + time + "\",\"event_type\":\"view\","
            + "\"user_id\":\"7\",\"product_id\":9" + extra + "}";
    }

    @Test void acceptsIsoAndCsvTimes() throws Exception {
        long iso=EventData.parse(json("2019-10-01T00:00:00+00:00","")).eventTime;
        long csv=EventData.parse(json("2019-10-01 00:00:00 UTC","")).eventTime;
        assertEquals(iso,csv);
        assertEquals(1569888000000L,iso);
        assertEquals(iso,EventData.parse(json("2019-10-01T07:00:00+07:00","")).eventTime);
    }

    @Test void categoryFallsBackToCodeAndIgnoresBlank() throws Exception {
        assertEquals("55",EventData.parse(json("2019-10-01 00:00:00 UTC",
            ",\"category_id\":\"55\",\"category_code\":\"a.b\"")).category);
        assertEquals("a.b",EventData.parse(json("2019-10-01 00:00:00 UTC",
            ",\"category_id\":\"\",\"category_code\":\"a.b\"")).category);
        assertNull(EventData.parse(json("2019-10-01 00:00:00 UTC",",\"brand\":\"\"")).category);
        assertNull(EventData.parse(json("2019-10-01 00:00:00 UTC",",\"brand\":\" \"")).brand);
    }

    @Test void rejectsBadType() {
        assertThrows(Exception.class,()->EventData.parse(
            json("2019-10-01 00:00:00 UTC","").replace("view","click")));
    }
}
