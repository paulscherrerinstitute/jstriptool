package ch.psi.jstriptool;

import ch.psi.jstriptool.Config.Curve;
import ch.psi.jstriptool.Config.DeepColor;
import ch.psi.jstriptool.Config.GridVisibility;
import ch.psi.jstriptool.Config.LabelColorAxisY;
import ch.psi.jstriptool.Config.SamplingMode;
import ch.psi.jstriptool.Config.Scale;
import java.awt.Color;
import java.io.File;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.Arrays;
import org.junit.After;
import org.junit.Before;
import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import static org.junit.Assert.*;

public class ConfigTest {

    @Rule
    public TemporaryFolder tmp = new TemporaryFolder();

    @Before
    public void setUp() {
        TestSupport.resetGlobals();
    }

    @After
    public void tearDown() {
        TestSupport.resetGlobals();
    }

    private File write(String... lines) throws IOException {
        File f = tmp.newFile();
        Files.write(f.toPath(), Arrays.asList(lines), StandardCharsets.UTF_8);
        return f;
    }

    private Config open(String... lines) throws IOException {
        Config c = new Config();
        c.open(write(lines));
        return c;
    }

    // ---------------------------------------------------------------- persistence

    @Test
    public void saveAndOpenRoundTrip() throws IOException {
        Config c = new Config();
        c.timespan = 1234;
        c.numSamples = 500;
        c.sampleInterval = 0.5;
        c.refreshInterval = 2.0;
        c.graphLineWidth = 3;
        c.gridXon = GridVisibility.all;
        c.gridYon = GridVisibility.none;
        c.axisYcolorStat = LabelColorAxisY.foreground;

        Curve a = c.insertCurve(0);
        a.name = "TEST:A";
        a.units = "mV";
        a.comment = "first";
        a.precision = 3;
        a.min = -5;
        a.max = 5;
        a.scale = Scale.logarithmic;
        a.plotStatus = false;
        Curve b = c.insertCurve(1);
        b.name = "TEST:B";
        b.precision = 1;
        b.min = 0;
        b.max = 10;
        b.plotStatus = true;

        File file = tmp.newFile();
        c.save(file);

        Config r = new Config();
        r.open(file);

        assertEquals(1234, r.timespan);
        assertEquals(500, r.numSamples);
        assertEquals(0.5, r.sampleInterval, 1e-9);
        assertEquals(2.0, r.refreshInterval, 1e-9);
        assertEquals(3, r.graphLineWidth);
        assertEquals(GridVisibility.all, r.gridXon);
        assertEquals(GridVisibility.none, r.gridYon);
        assertEquals(LabelColorAxisY.foreground, r.axisYcolorStat);
        assertEquals(2, r.getNumberCurves());
        assertEquals(Arrays.asList("TEST:A", "TEST:B"), r.getCurvesNames());

        assertEquals("mV", r.curves[0].units);
        assertEquals("first", r.curves[0].comment);
        assertEquals(3, r.curves[0].precision);
        assertEquals(-5.0, r.curves[0].min, 1e-9);
        assertEquals(5.0, r.curves[0].max, 1e-9);
        assertEquals(Scale.logarithmic, r.curves[0].scale);
        assertEquals(Boolean.FALSE, r.curves[0].plotStatus);
        assertFalse(r.curves[0].isEnabled());
        assertTrue(r.curves[1].isEnabled());
        for (int i = 0; i < Config.MAX_NUMBER_PLOTS; i++) {
            assertEquals("color " + i, c.colors[i].r, r.colors[i].r);
            assertEquals("color " + i, c.colors[i].g, r.colors[i].g);
            assertEquals("color " + i, c.colors[i].b, r.colors[i].b);
        }
    }

    @Test
    public void curveIndexOutOfRangeIsIgnored() throws IOException {
        Config c = open("Strip.Curve.99.Name BAD", "Strip.Curve.0.Name OK");
        assertEquals(Arrays.asList("OK"), c.getCurvesNames());
    }

    @Test
    public void colorIndexOutOfRangeIsIgnored() throws IOException {
        Config reference = new Config();
        Config c = open("Strip.Color.Color11 1 2 3", "Strip.Color.Color0 1 2 3");
        for (int i = 0; i < Config.MAX_NUMBER_PLOTS; i++) {
            assertEquals(reference.colors[i].r, c.colors[i].r);
        }
    }

    @Test
    public void graphLineWidthIsCappedAtTen() throws IOException {
        assertEquals(10, open("Strip.Option.GraphLineWidth 50").graphLineWidth);
    }

    @Test
    public void malformedNumbersFallBackToZero() throws IOException {
        Config c = open("Strip.Curve.0.Name X", "Strip.Curve.0.Min abc", "Strip.Curve.0.Precision x");
        assertEquals(0.0, c.curves[0].min, 0.0);
        assertEquals(0, c.curves[0].precision);
    }

    @Test
    public void unknownAndBlankLinesAreIgnored() throws IOException {
        Config c = open("", "   ", "Garbage line", "Strip", "Strip.Time", "Strip.Curve.0.Name X");
        assertEquals(Arrays.asList("X"), c.getCurvesNames());
    }

    @Test
    public void curveWithoutNameIsNotEnabled() throws IOException {
        Config c = open("Strip.Curve.0.Units V");
        assertEquals(1, c.getNumberCurves());
        assertFalse(c.curves[0].isEnabled());
    }

    @Test
    public void openFallsBackToLatin1WhenNotUtf8() throws IOException {
        File f = tmp.newFile();
        String text = "Strip.Curve.0.Name X\nStrip.Curve.0.Comment Temp\u00e9rature\n";
        Files.write(f.toPath(), text.getBytes(StandardCharsets.ISO_8859_1));
        Config c = new Config();
        c.open(f);
        assertEquals("Temp\u00e9rature", c.curves[0].comment);
    }

    @Test(expected = IOException.class)
    public void openMissingFileThrowsIOException() throws IOException {
        new Config().open(new File(tmp.getRoot(), "does-not-exist.stp"));
    }

    // ---------------------------------------------------------------- curve list

    @Test
    public void insertCurveShiftsExistingCurves() {
        Config c = new Config();
        c.insertCurve(0).name = "A";
        c.insertCurve(0).name = "B";
        c.insertCurve(1).name = "C";
        assertEquals(Arrays.asList("B", "C", "A"), c.getCurvesNames());
    }

    @Test
    public void removeCurveCompactsList() {
        Config c = new Config();
        for (String n : new String[]{"A", "B", "C"}) {
            c.insertCurve(c.getNumberCurves()).name = n;
        }
        assertEquals("B", c.removeCurve(1).name);
        assertEquals(Arrays.asList("A", "C"), c.getCurvesNames());
        assertEquals(2, c.getNumberCurves());
    }

    @Test
    public void invalidIndexesAreRejected() {
        Config c = new Config();
        assertNull(c.insertCurve(-1));
        assertNull(c.insertCurve(Config.MAX_NUMBER_PLOTS));
        assertNull(c.removeCurve(-1));
        assertNull(c.removeCurve(Config.MAX_NUMBER_PLOTS));
    }

    @Test
    public void numberOfCurvesStopsAtFirstGap() {
        Config c = new Config();
        c.curves[2] = new Curve();
        assertEquals(0, c.getNumberCurves());
        assertEquals(Arrays.asList(2), c.getCurvesIndexes());
    }

    @Test
    public void insertIntoFullConfigDropsLastCurve() {
        Config c = new Config();
        for (int i = 0; i < Config.MAX_NUMBER_PLOTS; i++) {
            c.insertCurve(i).name = "C" + i;
        }
        assertEquals(Config.MAX_NUMBER_PLOTS, c.getNumberCurves());
        c.insertCurve(0).name = "NEW";
        assertEquals(Config.MAX_NUMBER_PLOTS, c.getNumberCurves());
        assertEquals("NEW", c.curves[0].name);
        assertEquals("C8", c.curves[Config.MAX_NUMBER_PLOTS - 1].name);
    }

    // ---------------------------------------------------------------- load(String[])

    @Test
    public void loadCreatesOneCurvePerChannel() throws Exception {
        App.simulated = true; // no network: metadata lookup returns empty metadata
        Config c = new Config();
        c.load(new String[]{"A", "B"});
        assertEquals(Arrays.asList("A", "B"), c.getCurvesNames());
        assertEquals(20 * 60, c.timespan);
        assertEquals(Boolean.FALSE, c.curves[0].plotStatus); //False until metadata is read
    }

    @Test
    public void loadDiscardsPreviousCurves() throws Exception {
        App.simulated = true;
        Config c = new Config();
        c.insertCurve(0).name = "OLD1";
        c.insertCurve(1).name = "OLD2";
        c.load(new String[]{"NEW"});
        assertEquals(Arrays.asList("NEW"), c.getCurvesNames());
    }

    @Test
    public void loadIgnoresChannelsBeyondMaximum() throws Exception {
        App.simulated = true;
        String[] names = new String[Config.MAX_NUMBER_PLOTS + 5];
        for (int i = 0; i < names.length; i++) {
            names[i] = "CH" + i;
        }
        Config c = new Config();
        c.load(names);
        assertEquals(Config.MAX_NUMBER_PLOTS, c.getNumberCurves());
    }

    @Test
    public void loadSkipsBlankEntriesWithoutLosingFollowingChannels() throws Exception {
        App.simulated = true;
        Config c = new Config();
        c.load("A  B".split(" ")); // -> ["A", "", "B"]
        assertEquals(2, c.getNumberCurves());
        assertEquals(Arrays.asList("A", "B"), c.getCurvesNames());
    }

    // ---------------------------------------------------------------- sampling

    @Test
    public void zeroIntervalMeansMonitor() {
        Config c = new Config();
        c.sampleInterval = 0;
        assertEquals(SamplingMode.MONITOR, c.getSamplingMode());
        assertEquals(0.0, c.getSamplingInterval(), 0.0);
    }

    @Test
    public void tinyIntervalIsRaisedToMinimum() {
        Config c = new Config();
        c.sampleInterval = 0.0001;
        assertEquals(SamplingMode.POLLING, c.getSamplingMode());
        assertEquals(Config.MIN_SAMPLE_INTERVAL, c.getSamplingInterval(), 0.0);
    }

    @Test
    public void blockingModeNeverUsesMonitor() {
        TestSupport.setArguments("-sync");
        Config c = new Config();
        c.sampleInterval = 0;
        assertEquals(SamplingMode.POLLING, c.getSamplingMode());
        assertEquals(Config.MIN_BLOCKING_INTERVAL, c.getSamplingInterval(), 0.0);
    }

    // ---------------------------------------------------------------- clone

    @Test
    public void cloneIsDeepForCurves() {
        Config c = new Config();
        c.insertCurve(0).name = "A";
        c.timespan = 42;
        Config copy = c.clone();
        copy.curves[0].name = "CHANGED";
        copy.insertCurve(1).name = "EXTRA";
        assertEquals("A", c.curves[0].name);
        assertEquals(1, c.getNumberCurves());
        assertEquals(42, copy.timespan);
    }

    // ---------------------------------------------------------------- colours

    @Test
    public void deepColorClampsComponents() {
        DeepColor c = new DeepColor(-10, 70000, 100);
        assertEquals(0, c.r);
        assertEquals(65535, c.g);
        assertEquals(100, c.b);
        assertFalse(c.isDefault());
    }

    @Test
    public void defaultDeepColorMapsToNullColor() {
        DeepColor c = new DeepColor();
        assertTrue(c.isDefault());
        assertNull(c.toColor());
    }

    @Test
    public void deepColorRoundTripsThroughAwtColor() {
        Color awt = new Color(10, 200, 30);
        assertEquals(awt, new DeepColor(awt).toColor());
    }

    @Test
    public void colorFromString() {
        assertEquals(new Color(10, 20, 30), Config.getColorFromString("10, 20,30"));
        assertEquals(Color.RED, Config.getColorFromString("red"));
        assertNull(Config.getColorFromString(null));
        assertNull(Config.getColorFromString("notacolor"));
    }

    @Test
    public void stringFromColor() {
        assertEquals("1,2,3", Config.getStringFromColor(new Color(1, 2, 3)));
        assertEquals("", Config.getStringFromColor(null));
    }
}