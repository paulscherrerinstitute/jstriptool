package ch.psi.jstriptool;

import java.io.IOException;
import java.io.StringWriter;
import java.text.SimpleDateFormat;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Calendar;
import java.util.Date;
import java.util.List;
import org.junit.After;
import org.junit.Test;

import static org.junit.Assert.*;
import org.junit.Before;

public class PlotPanelFormatTest {
    
    @Before
    public void setUp() {
        ChannelValue.hideInvalid = false;
    }

    @After
    public void tearDown() {
        ChannelValue.hideInvalid = false;
    }    
    
 /** Builds a series from (time, value) pairs. */
    private static List<ChannelValue> series(double... timeValuePairs) {
        List<ChannelValue> ret = new ArrayList<>();
        for (int i = 0; i < timeValuePairs.length; i += 2) {
            ret.add(new ChannelValue(timeValuePairs[i + 1], (long) timeValuePairs[i], false));
        }
        return ret;
    }

    @SafeVarargs
    private static String render(List<ChannelValue>... series) throws IOException {
        StringWriter w = new StringWriter();
        PlotPanel.writeAlignedRecords(w, Arrays.asList(series), (j, v) -> String.valueOf(v));
        return w.toString();
    }

    private static String row(long time, String... cols) {
        StringBuilder sb = new StringBuilder(PlotPanel.DATE_TIME_FORMAT.format(time)).append("\t");
        for (String c : cols) {
            sb.append(c).append("\t");
        }
        return sb.append(System.lineSeparator()).toString();
    }

    @Test
    public void noSeriesWritesNothing() throws IOException {
        assertEquals("", render());
    }

    @Test
    public void sharedTimestampsProduceOneRowPerTimestamp() throws IOException {
        String out = render(series(1000, 1, 2000, 2), series(1000, 10, 2000, 20));
        assertEquals(row(1000, "1.0", "10.0") + row(2000, "2.0", "20.0"), out);
    }

    @Test
    public void seriesThatStartsLaterGetsNaNForEarlierRows() throws IOException {
        String out = render(series(1000, 1, 2000, 2, 3000, 3), series(3000, 30));
        assertEquals(row(1000, "1.0", "NaN") + row(2000, "2.0", "NaN") + row(3000, "3.0", "30.0"), out);
    }

    /** Old code took timestamps from series 0 only, so rows existing only in other series were lost. */
    @Test
    public void rowsFromLaterSeriesAreNotLostWhenFirstSeriesIsShorter() throws IOException {
        String out = render(series(3000, 3), series(1000, 10, 2000, 20, 3000, 30));
        assertEquals(row(1000, "NaN", "10.0") + row(2000, "NaN", "20.0") + row(3000, "3.0", "30.0"), out);
    }

    /** A disabled channel produces no points in the middle: values must stay under their own timestamps. */
    @Test
    public void gapInTheMiddleDoesNotShiftValues() throws IOException {
        String out = render(series(1000, 1, 4000, 4), series(1000, 10, 2000, 20, 3000, 30, 4000, 40));
        assertEquals(row(1000, "1.0", "10.0")
                + row(2000, "NaN", "20.0")
                + row(3000, "NaN", "30.0")
                + row(4000, "4.0", "40.0"), out);
    }

    @Test
    public void interleavedTimestampsAreMergedInOrder() throws IOException {
        String out = render(series(1000, 1, 3000, 3), series(2000, 20, 4000, 40));
        assertEquals(row(1000, "1.0", "NaN") + row(2000, "NaN", "20.0")
                + row(3000, "3.0", "NaN") + row(4000, "NaN", "40.0"), out);
    }

    @Test
    public void firstRowIsWrittenEvenIfAllZero() throws IOException {
        String out = render(series(1000, 0, 2000, 5));
        assertEquals(row(1000, "0.0") + row(2000, "5.0"), out);
    }

    @Test
    public void consecutiveIdenticalRowsAreSkipped() throws IOException {
        String out = render(series(1000, 1, 2000, 1, 3000, 1, 4000, 2));
        assertEquals(row(1000, "1.0") + row(4000, "2.0"), out);
    }

    @Test
    public void invalidValuesAreBlankedWhenHidden() throws IOException {
        ChannelValue.hideInvalid = true;
        List<ChannelValue> s = new ArrayList<>();
        s.add(new ChannelValue(1.0, 1000, false));
        s.add(new ChannelValue(2.0, 2000, true));
        assertEquals(row(1000, "1.0") + row(2000, "NaN"), render(s));
    }

    @Test
    public void formatterReceivesSeriesIndex() throws IOException {
        StringWriter w = new StringWriter();
        PlotPanel.writeAlignedRecords(w,
                Arrays.asList(series(1000, 1), series(1000, 2)),
                (j, v) -> "s" + j + "=" + v);
        assertEquals(row(1000, "s0=1.0", "s1=2.0"), w.toString());
    }    

    /** 'Y' is the week-based year in SimpleDateFormat; 'y' is the calendar year. */
    @Test
    public void dateTimePatternUsesCalendarYear() {
        String pattern = ((SimpleDateFormat) PlotPanel.DATE_TIME_FORMAT).toPattern();
        assertFalse("pattern must not use week-year: " + pattern, pattern.contains("Y"));
    }

    @Test
    public void lateDecemberKeepsCalendarYear() {
        Calendar cal = Calendar.getInstance(PlotPanel.DATE_TIME_FORMAT.getTimeZone());
        cal.clear();
        cal.set(2026, Calendar.DECEMBER, 29, 12, 34, 56);
        cal.set(Calendar.MILLISECOND, 789);
        Date date = cal.getTime();
        assertEquals("29/12/26 12:34:56.789", PlotPanel.DATE_TIME_FORMAT.format(date));
    }
}