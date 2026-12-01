package ch.psi.jstriptool;

import org.junit.Test;

import static org.junit.Assert.*;

public class ConfigPanelRendererTest {

    private final ConfigPanel.ScientificNotationRenderer renderer = new ConfigPanel.ScientificNotationRenderer();

    /** Min/Max are Double columns; clearing a cell stores null and the renderer must cope. */
    @Test
    public void nullValueRendersEmpty() {
        renderer.setValue(null);
        assertEquals("", renderer.getText());
    }

    @Test
    public void tinyValuesUseScientificNotation() {
        renderer.setValue(0.0001);
        assertTrue(renderer.getText(), renderer.getText().endsWith("E-4"));
    }

    @Test
    public void normalValuesUseDefaultFormat() {
        renderer.setValue(5.0);
        assertEquals("5.0", renderer.getText());
    }

    @Test
    public void zeroIsNotScientific() {
        renderer.setValue(0.0);
        assertEquals("0.0", renderer.getText());
    }

    @Test
    public void nonNumbersUseToString() {
        renderer.setValue("abc");
        assertEquals("abc", renderer.getText());
    }
}