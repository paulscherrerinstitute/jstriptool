package ch.psi.jstriptool;

import ch.psi.jstriptool.Config.Curve;
import ch.psi.jstriptool.PlotPanel.SeriesInfo;
import java.awt.Color;
import java.util.logging.Logger;

/**
 *
 */
public final class Series {

    public Color color = null;
    String name;
    double rangeMin = Double.NaN;
    double rangeMax = Double.NaN;
    String units = "";
    String desc = "";
    String format = "";
    String truncatedFormat = "%s";
    String expFormat = "";
    int lineWidth = 1;
    int numSamples = 7200;

    int precision;
    boolean logarithmic;
    private volatile boolean connected;

    public Series(String name) {
        setName((name == null) ? "" : name);
    }

    public Series(String name, Color color) {
        this(name);
        this.color = color;
    }

    public Series(String name, Color color, int precision, double min, double max) {
        this(name, color);
        setPrecision(precision);
        
        if (isValidRange(min,max)){
            setRange(min, max);
        } else {
            Logger.getLogger(Series.class.getName()).warning("Series " + name + " has invalid range - fall back to auto-range");
            setAutoRange();
        }                        
        
    }

    public Series(String name, Color color, int precision, double min, double max, String units) {
        this(name, color, precision, min, max);
        this.units = units;
    }

    public Series(String name, Color color, int precision, double min, double max, String units, String desc) {
        this(name, color, precision, min, max, units);
        this.desc = desc;
    }

    public Series(String name, Color color, int precision, double min, double max, String units, String desc, boolean logarithmic, int lineWidth, int numSamples) {
        this(name, color, precision, min, max, units, desc);
        this.logarithmic = logarithmic;
        this.lineWidth = lineWidth;
        this.numSamples = numSamples;
    }

    public static Series create(Curve c, Color color, int lineWidth, int numSamples) {
        return new Series(c.name, color,
                c.precision, c.min, c.max, c.units, c.comment, c.scale == Config.Scale.logarithmic, lineWidth, numSamples);
    }

    public String getName() {
        return name;
    }

    public void setName(String name) {
        this.name = name;
    }

    public Color getColor() {
        if ((color == null) && (getPlot() != null)) {
            return getPlot().getSeriesColor(this);
        }
        return color;
    }

    public void setColor(Color color) {
        this.color = color;
        if (getPlot() != null) {
            getPlot().setSeriesColor(this, color);
        }
    }

    public int getIndex() {
        SeriesInfo info = getPlot().getSeriesInfo(this);
        if (info == null) {
            return -1;
        }
        return info.index;
    }

    public void appendTerminator() {
        getPlot().addTerminator(getIndex());
    }

    public void appendData(double value) {
        getPlot().add(getIndex(), value);
    }

    public void appendData(long time, double value) {
        getPlot().add(getIndex(), time, value);
    }

    public double getRangeMin() {
        return rangeMin;
    }

    public double getRangeMax() {
        return rangeMax;
    }


    public void setRange(double min, double max) {                
        assertValidRange(min,max);            
        rangeMin = min;
        rangeMax = max;
        if (getIndex() >= 0) {            
            if (isAutoRange(min ,max)) {
                getPlot().setAxisAutoScale(getIndex());                
            } else {
                getPlot().setAxisScale(getIndex(), getRangeMin(), getRangeMax());
            }
        }
    }
    
    public void setAutoRange() {                
        setRange(Double.NaN, Double.NaN);
    }
    
    public boolean isAutoRange() {
        return isAutoRange(rangeMin, rangeMax);
    }

    public static boolean isAutoRange(double min, double max) {
        return Double.isNaN(min) || Double.isNaN(max) ||
                ((min==0) && (max==0));
    }
    
    public static boolean isValidRange(double min, double max) {
        return (max>min) || isAutoRange(min, max);
    }    
    
    public static void assertValidRange(double min, double max) {
        if (!isValidRange(min, max)){
            throw new RuntimeException("Invalid range: [" + min + ", " + max + "]");
        }
    }

    public void setUnits(String value) {
        units = value;
    }

    public String getUnits() {
        return units;
    }

    public void setDesc(String value) {
        desc = value;
    }

    public String getDesc() {
        return desc;
    }

    public void setPrecision(int value) {       
        precision = Math.max(value, 0);
        format = "%1." + precision + "f";
        expFormat = "%." + Math.min(8, precision) + "G";
    }

    public int getPrecision() {
        return precision;
    }

    public void setLogaritimic(boolean value) {
        logarithmic = value;
        if (getIndex() >= 0) {
            getPlot().setLogarithmic(getIndex(), value);
        }
    }

    public boolean isLogaritimic() {
        return logarithmic;
    }

    public ChannelValue getLastValue() {
        return getPlot().getLastItem(getIndex());
    }

    public int getItemCount() {
        return getPlot().getItemCount(getIndex());
    }

    public void setActive() {
        if (getIndex() >= 0) {
            if (getPlot().getActiveSeriesIndex() != getIndex()) {
                getPlot().setActiveSeries(getIndex());
                getPlot().notifyUpdate();
            }
        }
    }

    public boolean isActive() {
        if (getIndex() >= 0) {
            return getPlot().getActiveSeriesIndex() == getIndex();
        }
        return false;
    }   

    public void setConnected(boolean connected) {
        this.connected = connected;
    }

    public boolean isConnected() {
        return connected;
    }

    PlotPanel getPlot() {
        return App.getGraphPanel().getPlot();
    }

    String toString(double value, boolean allowExponential, boolean showUnits, boolean truncate) {

        String ret = String.format(truncate ? truncatedFormat : format, value);
        if (allowExponential && (ret.length() > 10)) {
            ret = String.format(expFormat, value);
        }
        if (showUnits) {
            if ((units != null) && (!units.isEmpty())) {
                ret += " " + units;
            }
        }
        return ret;
    }

}
