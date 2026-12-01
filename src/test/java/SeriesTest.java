package ch.psi.jstriptool;

import java.util.Locale;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.*;

/**
 * Only the plot-independent parts of Series are covered: the multi-argument
 * constructors call getPlot() (the GraphFrame singleton), which does not exist headless.
 */
public class SeriesTest {

    private Locale oldLocale;

    @Before
    public void setUp() {
        oldLocale = Locale.getDefault();
        Locale.setDefault(Locale.US);
    }

    @After
    public void tearDown() {
        Locale.setDefault(oldLocale);
    }

    @Test
    public void nullNameBecomesEmpty() {
        assertEquals("", new Series(null).getName());
    }

    @Test
    public void formatsValueWithPrecision() {
        Series s = new Series("x");
        s.setPrecision(2);
        assertEquals("3.14", s.toString(3.14159, false, false, false));
    }

    @Test
    public void negativePrecisionIsClampedToZero() {
        Series s = new Series("x");
        s.setPrecision(-3);
        assertEquals(0, s.getPrecision());
        assertEquals("3", s.toString(2.6, false, false, false));
    }

    @Test
    public void unitsAreAppendedOnlyWhenRequestedAndNotBlank() {
        Series s = new Series("x");
        s.setPrecision(2);
        assertEquals("3.14", s.toString(3.14159, false, true, false));
        s.setUnits("mV");
        assertEquals("3.14 mV", s.toString(3.14159, false, true, false));
        assertEquals("3.14", s.toString(3.14159, false, false, false));
    }

    @Test
    public void switchesToExponentialWhenTooLong() {
        Series s = new Series("x");
        s.setPrecision(3);
        assertEquals("1.23E+11", s.toString(123456789012.0, true, false, false));
        assertEquals("123456789012.000", s.toString(123456789012.0, false, false, false));
    }

    @Test
    public void truncatedFormatIgnoresPrecision() {
        Series s = new Series("x");
        s.setPrecision(5);
        assertEquals("1.5", s.toString(1.5, true, false, true));
    }

    @Test
    public void autoRangeDetection() {
        assertTrue(Series.isAutoRange(Double.NaN, 1));
        assertTrue(Series.isAutoRange(1, Double.NaN));
        assertTrue(Series.isAutoRange(0, 0));
        assertFalse(Series.isAutoRange(0, 1));
        assertFalse(Series.isAutoRange(-1, 0));
    }

    @Test
    public void rangeValidation() {
        assertTrue(Series.isValidRange(0, 1));
        assertTrue(Series.isValidRange(0, 0));
        assertTrue(Series.isValidRange(Double.NaN, Double.NaN));
        assertFalse(Series.isValidRange(1, 0));
        assertFalse(Series.isValidRange(5, 5));
    }

    @Test(expected = RuntimeException.class)
    public void assertValidRangeRejectsInvertedRange() {
        Series.assertValidRange(10, 1);
    }

    @Test
    public void connectionFlagCanBeSetAndCleared() {
        Series s = new Series("x");
        assertFalse(s.isConnected());
        s.setConnected(true);
        assertTrue(s.isConnected());
        s.setConnected(false);
        assertFalse(s.isConnected());
    }
}