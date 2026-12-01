package ch.psi.jstriptool;

import java.util.Map;
import org.epics.ca.data.AlarmSeverity;
import org.epics.ca.data.Timestamped;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.*;

public class ChannelValueTest {

    @Before
    public void setUp() {
        ChannelValue.hideInvalid = false;
    }

    @After
    public void tearDown() {
        ChannelValue.hideInvalid = false;
    }

    @Test
    public void displayValueReturnsValue() {
        assertEquals(1.5, new ChannelValue(1.5, 0, false).displayValue(), 0.0);
    }

    @Test
    public void nullValueDisplaysAsNaN() {
        assertTrue(Double.isNaN(new ChannelValue(null, 0, false).displayValue()));
    }

    @Test
    public void invalidValueIsShownUnlessHidden() {
        ChannelValue v = new ChannelValue(2.0, 0, true);
        assertEquals(2.0, v.displayValue(), 0.0);
        ChannelValue.hideInvalid = true;
        assertTrue(Double.isNaN(v.displayValue()));
        assertEquals(2.0, new ChannelValue(2.0, 0, false).displayValue(), 0.0);
    }

    @Test
    public void emptyIsInvalidNaNWithCurrentTime() {
        long before = System.currentTimeMillis();
        ChannelValue e = ChannelValue.empty();
        assertTrue(e.invalid());
        assertTrue(Double.isNaN(e.value()));
        assertTrue(e.timestamp() >= before);
    }

    @Test
    public void nullSourcesProduceNull() {
        assertNull(ChannelValue.fromCa(null));
        assertNull(ChannelValue.fromPva(null));
    }

    @Test
    public void fromCaConvertsDoubleValue() {        
        Timestamped ts = TestSupport.stub(Timestamped.class, Map.of(
                "getValue", 4.25,
                "getMillis", 1234L,
                "getAlarmSeverity", AlarmSeverity.INVALID_ALARM));
        ChannelValue v = ChannelValue.fromCa(ts);
        assertNotNull(v);
        assertEquals(4.25, v.value(), 0.0);
        assertEquals(1234L, v.timestamp());
        assertTrue(v.invalid());
    }

    @Test
    public void fromCaWithoutAlarmIsValid() {
        Timestamped ts = TestSupport.stub(Timestamped.class, Map.of(
                "getValue", 1.0,
                "getMillis", 5L));
        assertFalse(ChannelValue.fromCa(ts).invalid());
    }

    @Test
    public void fromCaRejectsNonDoubleValue() {
        Timestamped ts = TestSupport.stub(Timestamped.class, Map.of(
                "getValue", "text",
                "getMillis", 5L));
        assertNull(ChannelValue.fromCa(ts));
    }
}