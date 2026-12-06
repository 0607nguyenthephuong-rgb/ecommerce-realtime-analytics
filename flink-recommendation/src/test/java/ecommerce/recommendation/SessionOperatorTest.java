package ecommerce.recommendation;

import org.junit.jupiter.api.Test;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import static org.junit.jupiter.api.Assertions.*;

class SessionOperatorTest {
    private EventData event(String id, long minute) {
        EventData e = new EventData();
        e.eventId=id; e.userId=101; e.productId=1; e.eventTime=minute*60000;
        return e;
    }

    @Test void boundaryAndLateBridge() throws Exception {
        List<EventData> events=new ArrayList<>(Arrays.asList(event("a",0),event("c",61)));
        assertEquals(2,SessionOperator.canonicalSessions(events).size());
        events.add(event("b",30));
        assertEquals(2,SessionOperator.canonicalSessions(events).size());
        events.add(event("bridge",31));
        List<List<EventData>> merged=SessionOperator.canonicalSessions(events);
        assertEquals(1,merged.size());
        assertEquals(4,merged.get(0).size());
        assertEquals("a",merged.get(0).get(0).eventId);
        assertEquals(SessionOperator.sessionKey(merged.get(0)),
                     SessionOperator.sessionKey(Arrays.asList(event("a",0))));
        assertEquals("d0d8ab7d52174da4004df478993bd9f318f0828231c1b26f8da71705811642bf",
                     SessionOperator.sessionKey(merged.get(0)));
    }

    @Test void thirtyMinuteBoundaryIsInclusive() {
        assertEquals(1,SessionOperator.canonicalSessions(new ArrayList<>(
            Arrays.asList(event("a",0),event("b",30)))).size());
        assertEquals(2,SessionOperator.canonicalSessions(new ArrayList<>(
            Arrays.asList(event("a",0),event("b",31)))).size());
    }

    @Test void timersAreCoalescedPerMinute() {
        long a=SessionOperator.closeTimer(0), b=SessionOperator.closeTimer(59_999);
        assertEquals(a,b);
        assertEquals(0,a%60000);
        assertTrue(a >= 35*60000+1);
    }

    @Test void fastPathOnlyForNewerEventInsideGap() {
        long gap=30*60000L;
        assertTrue(SessionOperator.extendsCurrentSession(1000L,2000L,true));
        assertFalse(SessionOperator.extendsCurrentSession(1000L,1000L,true));
        assertFalse(SessionOperator.extendsCurrentSession(1000L,500L,true));
        assertFalse(SessionOperator.extendsCurrentSession(1000L,1000L+gap+1,true));
        assertFalse(SessionOperator.extendsCurrentSession(1000L,2000L,false));
        assertFalse(SessionOperator.extendsCurrentSession(null,2000L,true));
    }
}
