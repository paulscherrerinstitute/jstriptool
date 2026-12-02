package ch.psi.jstriptool;

import java.util.HashMap;
import java.util.Map;
import org.epics.ca.data.Graphic;
import org.junit.Test;

import static org.junit.Assert.*;

public class ChannelMetadataTest {

    private static Graphic graphic(String units, int precision, double low, double high) {
        Map<String, Object> m = new HashMap<>();
        m.put("getUnits", units);
        m.put("getPrecision", Short.valueOf((short) precision));
        m.put("getLowerDisplay", Double.valueOf(low));
        m.put("getUpperDisplay", Double.valueOf(high));
        return TestSupport.stub(Graphic.class, m);
    }

    @Test
    public void validLimitsAreKept() {
        ChannelMetadata md = ChannelMetadata.fromCa(graphic("mV", 3, -10, 10), "desc");
        assertEquals("mV", md.units());
        assertEquals(3, md.precision());
        assertEquals(-10.0, md.low(), 0.0);
        assertEquals(10.0, md.high(), 0.0);
        assertEquals("desc", md.description());
        assertFalse(md.isAutoRange());
    }

    @Test
    public void missingLimitsMeanAutoRange() {
        ChannelMetadata md = ChannelMetadata.fromCa(graphic("", 0, 0, 0), "");
        assertTrue(md.isAutoRange());
        assertEquals(0.0, md.low(), 0.0);
        assertEquals(0.0, md.high(), 0.0);
    }

    @Test
    public void invertedLimitsMeanAutoRange() {
        ChannelMetadata md = ChannelMetadata.fromCa(graphic("", 0, 5, 1), "");
        assertTrue(md.isAutoRange());
    }

    @Test
    public void nullUnitsBecomeEmptyString() {
        assertEquals("", ChannelMetadata.fromCa(graphic(null, 0, 0, 1), "").units());
    }

    @Test
    public void emptyMetadataIsAutoRange() {
        ChannelMetadata e = ChannelMetadata.empty();
        assertTrue(e.isAutoRange());
        assertEquals("", e.units());
        assertEquals("", e.description());
        assertEquals(0, e.precision());
    }
}