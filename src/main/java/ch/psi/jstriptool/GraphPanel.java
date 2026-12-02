package ch.psi.jstriptool;

import java.awt.Color;
import java.awt.event.ActionEvent;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Logger;
import javax.swing.JMenuItem;
import javax.swing.SwingUtilities;
import javax.swing.Timer;
import org.apache.commons.lang3.tuple.Pair;

/**
 *
 */
public class GraphPanel extends javax.swing.JPanel {
    
    static final int MAX_PENDING_SAMPLES = 100_000;
    static final long PANEL_UPDATE_PERIOD_NANOS = TimeUnit.MILLISECONDS.toNanos(500);
    
    final boolean blocking;
    final Object valueLock = new Object();
    final ArrayDeque<Pair<Long, ChannelValue[]>> valueQueue = new ArrayDeque<>();   // replaces valueList
    final AtomicBoolean plotScheduled = new AtomicBoolean();
    final AtomicBoolean sampleScheduled = new AtomicBoolean();
    private long lastPanelUpdateNanos;
    final Object cacheLock = new Object();
    private Map<Channel, ChannelValue> cache = new HashMap<>();    
    Timer redrawTimer;
    volatile ScheduledExecutorService sampleScheduler;
    final List<Channel> channels = new ArrayList<>();    
    volatile Config config;
    int numberOfSeries;
    
    
    public GraphPanel() {
        javax.swing.JPopupMenu.setDefaultLightWeightPopupEnabled(false);        
        initComponents();
        plotPanel.setDurationMillis(60000);
        plotPanel.addPopupMenuItem(null);
        plotPanel.setAntiAliasing(App.isAntiAliasing());
        plotPanel.setMarkersVisible(App.isMarkersVisible());
        JMenuItem menuShowConfig = new JMenuItem("Show Config Window");
        menuShowConfig.addActionListener((ActionEvent e) -> {
            App.configFrame.setVisible(true);
        });
        plotPanel.addPopupMenuItem(menuShowConfig);    
        blocking = App.isBlocking();
    }
    
    
    void putCache(Channel channel, ChannelValue value) {
        synchronized (cacheLock) {
            cache.put(channel, value);
        }
    }    

    Map<Channel, ChannelValue> getCache() {
        synchronized (cacheLock) {            
            return new HashMap<>(cache);
        }
    }    

    Map<Channel, ChannelValue> clearCache() {
        synchronized (cacheLock) {
            var batch = cache;
            cache = new HashMap<>();
            return batch;
        }
    }    
    
    PlotPanel getPlot() {
        return plotPanel;
    }

    void addSeries(Config.Curve c, Color color, int index) {
        numberOfSeries++;
        Series series = Series.create(c, color, config.graphLineWidth, config.numSamples);
        series.setActive();
        plotPanel.addSeries(series, c.isEnabled());
        panelSeriesSet.addSeries(series);
        repaint();

        if (!App.isSimulated()) {
            Channel pv = new Channel(c.name) {
                protected void onConnected() {
                    series.setConnected(true);
                    if (!blocking && c.isEnabled()) {
                        updateAsync(this);
                    }
                }
                protected void onDisconnected() {                   
                    if (App.timeMode.isLocalTime()) {
                        addValue(this, ChannelValue.empty());   //Removes flat line
                    }                    
                     series.setConnected(false);
                }
            };
            if (!blocking) {
                pv.setMonitor(value -> addValue(pv, value));
            }            
            putCache(pv, null);
            synchronized (channels) {
                channels.add(pv);
            }
        }
    }
    
    void addValue(Channel pv, ChannelValue value){
        var config = this.config;
        if ((config!=null) && (value!=null) &&(pv != null)) {
            putCache(pv, value);
            if (config.getSamplingMode() == Config.SamplingMode.MONITOR) {
                scheduleSample();
            }
         }
    }

    /** MONITOR mode: many events arriving together produce a single sample. */
    private void scheduleSample() {
        var scheduler = sampleScheduler;
        if ((scheduler != null) && sampleScheduled.compareAndSet(false, true)) {
            try {
                scheduler.execute(() -> {
                    sampleScheduled.set(false);   // reset first: events arriving meanwhile schedule a new sample
                    updateValues();
                });
            } catch (RejectedExecutionException ex) {   // stop() raced with a late callback
                sampleScheduled.set(false);
            }
        }
    }    
    
    /** At most one plotValues() pending on the EDT, however many samples arrive. */
    private void schedulePlot() {
        if (plotScheduled.compareAndSet(false, true)) {
            SwingUtilities.invokeLater(() -> {
                plotScheduled.set(false);
                plotValues();
            });
        }
    }    

    public void removeSeries(int index) {
        if (plotPanel.getActiveSeriesIndex() == index) {
            setActive(plotPanel.getPlotSeries((index == 0) ? 1 : 0));
        }
        numberOfSeries--;
        plotPanel.removeSeries(index);
        panelSeriesSet.removeSeries(index);
        repaint();
        if (!App.isSimulated()) {
            Channel channel = null;
            synchronized (channels) {
                channel = channels.get(index);
                channels.remove(index);
            }
            if (channel != null) {
                channel.close();
            }
        }
    }

    public void setActive(Series series) {
        if (!series.isActive()) {
            series.setActive();
            panelSeriesSet.setSeriesActive(series);
            updateAxisColor();
        }
    }

    void updateAxisColor() {
        if (config != null) {
            Series active = panelSeriesSet.getActiveSeries();
            if ((active != null) && (config.axisYcolorStat == Config.LabelColorAxisY.selectedCurve)) {
                plotPanel.setRangeAxisColor(plotPanel.getActiveSeriesIndex(), active.getColor());
            } else {
                plotPanel.setRangeAxisColor(config.foreground.toColor());
            }
            plotPanel.setDomainAxisColor(config.foreground.toColor());
        } else {
            plotPanel.setDomainAxisColor(null);
            plotPanel.setRangeAxisColor(null);
        }
    }

    public void clear() {
        plotPanel.removeAllSeries();
        panelSeriesSet.clear();
        updateAxisColor();
        repaint();

    }
    
    void start() {
        stop();
        config = App.getConfig();
        numberOfSeries = 0;        
        //Anti-aliasing        
        int series = (config == null) ? 0 : config.getNumberCurves();
        if (series > 0) {
            plotPanel.start();
            plotPanel.setPlotBackgroundColor(config.background.toColor());
            plotPanel.setPlotGridColor(config.grid.toColor());
            plotPanel.setDomainAxisColor(config.foreground.toColor());
            plotPanel.setGridXVisible(config.gridXon != Config.GridVisibility.none, config.gridXon == Config.GridVisibility.all);
            plotPanel.setGridYVisible(config.gridYon != Config.GridVisibility.none, config.gridYon == Config.GridVisibility.all);
            plotPanel.setDurationMillis(config.timespan * 1000);
            for (int i = 0; i < series; i++) {
                addSeries(config.curves[i], config.colors[i].toColor(), i);
            }
            startSampleTimer(true);
            startRedrawTimer(true);
            plotPanel.repaint();
            SwingUtilities.invokeLater(() -> {
                setActive(plotPanel.getPlotSeries(0));
            });

        }
        updateAxisColor();
        if (SwingUtilities.isEventDispatchThread()) {
            panelSeriesSet.update();
        }
    }
    
    PlotPanel getPlotPanel(){
        return plotPanel;
    }
    
    public void reset() {
        var started = plotPanel.isStarted();
        plotPanel.clear();        
        try{
            if (!started){
                start();
            } else {
                updateAsync();
            }
        } catch (Exception ex){
            Logger.getLogger(GraphPanel.class.getName()).warning(() -> "Error resetting plot: " + ex);
        }
    }

    void updateAsync(){
        Channel[] channels = getChannels();
        for (int index = 0; index<channels.length; index++) {
            if (config.curves[index].isEnabled()){
                updateAsync(channels[index]);
            }
        }        
    }

    void startRedrawTimer(boolean triggerImmediately) {
        if (redrawTimer != null) {
            redrawTimer.stop();
            redrawTimer = null;
        }
        if (config.refreshInterval > 0) {
            redrawTimer = new Timer((int) (config.refreshInterval * 1000), (ActionEvent e) -> {
                plotValues();
            });
            if (triggerImmediately) {
                redrawTimer.setInitialDelay(0);
            }
            redrawTimer.start();
        }
    }

    void startSampleTimer(boolean triggerImmediately) {
        if (sampleScheduler != null) {
            sampleScheduler.shutdown();
            sampleScheduler = null;
        }
        var cfg = config;
        if (cfg == null) {
            return;
        }
        sampleScheduler = Executors.newSingleThreadScheduledExecutor();
        if (cfg.getSamplingMode() == Config.SamplingMode.POLLING) {
            long period = (long) (cfg.getSamplingInterval() * 1000);
            if (blocking){
                sampleScheduler.scheduleWithFixedDelay(this::updateValues, triggerImmediately ? 0 : period, period, TimeUnit.MILLISECONDS);
            } else {
                sampleScheduler.scheduleAtFixedRate(this::updateValues, triggerImmediately ? 0 : period, period, TimeUnit.MILLISECONDS);
            }
        } else {
            scheduleSample();
        }
        // MONITOR: the executor is used on demand by scheduleSample()
    }

    void updateValues() {
        var config = this.config;
        try {
            if ((config == null) || !getPlot().isStarted()) {
                return;
            }
            long millis = System.currentTimeMillis();
            int series = getSeriesCount();
            ChannelValue[] values = new ChannelValue[series];
            Channel[] channels = getChannels();
            if (!App.isSimulated() && channels.length != values.length) {
                Logger.getLogger(GraphPanel.class.getName()).warning("Channel count does not match series count");
                return;
            }
            var cache = App.timeMode.isSparse() ? clearCache() : getCache();
            for (int i = 0; i < series; i++) {
                ChannelValue value = null;
                try {                    
                    if (config.curves[i].isEnabled()) {
                        if (App.isSimulated()) {
                            double v = Math.random() * (config.curves[i].max - config.curves[i].min) + config.curves[i].min;
                            value = new ChannelValue(v, System.currentTimeMillis(), false);
                        } else {
                            if (blocking) {
                                value = channels[i].readValue();
                            } else {
                                value = cache.get(channels[i]);
                            }
                        }                        
                    }
                } catch (Exception ex) {
                    String channelName = channels[i].name;
                    Logger.getLogger(GraphPanel.class.getName()).warning(() -> "Error adding channel: " + channelName + " value: " + ex);
                }
                values[i] = value;
            }
            synchronized (valueLock) {
                valueQueue.addLast(Pair.of(millis, values));
                while (valueQueue.size() > MAX_PENDING_SAMPLES) {
                    valueQueue.removeFirst();          // drop oldest if the EDT cannot keep up
                }
            }
            if (config.refreshInterval <= 0) {
                schedulePlot();
            }
        } catch (Exception ex) {
            Logger.getLogger(GraphPanel.class.getName()).fine(() -> "Error updating plot: " + ex);
        }
    }

    void plotValues() {
        try {
            List<Pair<Long, ChannelValue[]>> values;
            synchronized (valueLock) {
                values = new ArrayList<>(valueQueue);
                valueQueue.clear();
            }
            if (getPlot().isStarted() && !values.isEmpty()) {
                for (var val : values) {
                    var localTimestamp = val.getLeft();
                    var channelValues = val.getRight();
                    for (int i = 0; i < channelValues.length; i++) {
                        var channelValue = channelValues[i];                        
                        if (channelValue!=null){
                            var timestamp = App.timeMode.isLocalTime() ? localTimestamp : channelValue.timestamp();
                            getPlot().add(i, timestamp, channelValue.displayValue());
                        }
                    }
                }
                getPlot().notifyUpdate();
            }
        } catch (Exception ex) {
            Logger.getLogger(GraphPanel.class.getName()).fine(() -> "Error plotting values: " + ex);
        }
        long now = System.nanoTime();
        if ((now - lastPanelUpdateNanos) >= PANEL_UPDATE_PERIOD_NANOS) {
            lastPanelUpdateNanos = now;
            panelSeriesSet.update();
        }
    }

    void stop() {
        if (plotPanel != null) {
            plotPanel.pause();
        }
        if (sampleScheduler != null) {
            sampleScheduler.shutdownNow();
            sampleScheduler = null;
        }
        if (redrawTimer != null) {
            redrawTimer.stop();
            redrawTimer = null;
        }
        synchronized (channels) {
            for (Channel channel: channels) {
                channel.close();
            }
            channels.clear();
        }
        synchronized (valueLock) {
            valueQueue.clear();
        }
        sampleScheduled.set(false);
        plotScheduled.set(false);
        
        numberOfSeries = 0;
        clearCache();
        config = null;
        clear();
    }

    int getSeriesCount() {
        return numberOfSeries;
    }

    Channel getChannel(int index){
        synchronized (channels) {
            if (index < channels.size()){
                return channels.get(index);
            }
        }
        return null;
    }

    Channel[] getChannels(){
        synchronized (channels) {
            return channels.toArray(new Channel[0]);
        }
    }



    boolean isRunning() {
        return (config != null) && (getSeriesCount() > 0);
    }
    
    
    boolean isStarted() {
        return (config != null) ;
    }


    void updateAsync(Channel channel) {
        if (channel != null){
            channel.getAsync().handle((value, ex) -> {
                if (ex == null) {
                    addValue(channel, value);
                } else {
                    Logger.getLogger(GraphPanel.class.getName()).fine(() -> "Error updating channel: " + ex);
                }
                return value;
            });
        }
    }


    public void setEnabled(int index, boolean value) {
        if (isRunning() && index < config.getNumberCurves()) {
            boolean enabled = config.curves[index].isEnabled();
            if (enabled!=value){
                if (App.isSimulated()) {
                    config.curves[index].plotStatus = value;
                    plotPanel.series.get(index).setLineExtension(value);
                    return;
                }
                Channel channel = getChannel(index);
                if (channel == null) {
                    throw new IllegalArgumentException("Invalid channel index: " + index);
                }
                if (App.timeMode.isLocalTime() && !value) {
                    addValue(channel, ChannelValue.empty());
                    if (!blocking) {
                        updateValues();
                    }
                }
                config.curves[index].plotStatus = value;
                plotPanel.series.get(index).setLineExtension(value);
                if (App.timeMode.isLocalTime() && value) {
                    updateAsync(channel);
                }
            }
        }
    }

    public void setLog(int index, boolean value) {
        if (isRunning() && index < config.getNumberCurves()) {
            config.curves[index].scale = value ? Config.Scale.logarithmic : Config.Scale.linear;
            plotPanel.series.get(index).plotSeries.setLogaritimic(value);
            panelSeriesSet.updateSeries(index);
        }
    }

    public void setPrec(int index, int value) {
        if (isRunning() && index < config.getNumberCurves()) {
            config.curves[index].precision = value;
            plotPanel.series.get(index).plotSeries.setPrecision(value);
            panelSeriesSet.updateSeries(index);
        }
    }

    public void setRange(int index, double min,  double max) {
        if (isRunning() && index < config.getNumberCurves()) {            
            plotPanel.series.get(index).plotSeries.setRange(min, max);
            config.curves[index].min = min;
            config.curves[index].max = max;
            panelSeriesSet.updateSeries(index);
        }
    }

    public void setUnits(int index, String value) {
        if (isRunning() && index < config.getNumberCurves()) {
            config.curves[index].units = value;
            plotPanel.series.get(index).plotSeries.setUnits(value);
            panelSeriesSet.updateSeries(index);
        }
    }

    public void setDesc(int index, String value) {
        if (isRunning() && index < config.getNumberCurves()) {
            config.curves[index].comment = value;
            plotPanel.series.get(index).plotSeries.setDesc(value);
            panelSeriesSet.updateSeries(index);
        }
    }

    public void setColor(int index, Color value) {
        if (isRunning() && index < config.getNumberCurves()) {
            var deepColor = (value==null) ? new Config.DeepColor() : new Config.DeepColor(value);
            config.colors[index] = deepColor;
            plotPanel.series.get(index).plotSeries.setColor(value);
            panelSeriesSet.updateSeries(index);
        }
    }

    public void setBackgroundColor(Color value) {
        if (config != null) {
            config.background = value == null ? new Config.DeepColor() : new Config.DeepColor(value);
            plotPanel.setPlotBackgroundColor(value);
        }
    }

    public void setGridColor(Color value) {
        if (config != null) {
            config.grid = value == null ? new Config.DeepColor() : new Config.DeepColor(value);
            plotPanel.setPlotGridColor(value);
        }
    }

    public void setForegroundColor(Color value) {
        if (config != null) {
            config.foreground = value == null ? new Config.DeepColor() : new Config.DeepColor(value);
            updateAxisColor();
        }
    }

    public void setLabelColorAxisY(Config.LabelColorAxisY value) {
        if (config != null) {
            config.axisYcolorStat = value;
            updateAxisColor();
        }
    }

    public void setGridX(Config.GridVisibility value) {
        if (config != null) {
            config.gridXon = value;
            plotPanel.setGridXVisible(value != Config.GridVisibility.none, value == Config.GridVisibility.all);
        }
    }

    public void setGridY(Config.GridVisibility value) {
        if (config != null) {
            config.gridYon = value;
            plotPanel.setGridYVisible(value != Config.GridVisibility.none, value == Config.GridVisibility.all);
        }
    }

    public void setLineWidth(int value) {
        if (config != null) {
            config.graphLineWidth = value;
            plotPanel.setLineWidth(value);
        }
    }

    public void setRedrawInterval(double value) {
        if (config != null) {
            if (config.refreshInterval != value) {
                config.refreshInterval = value;
                startRedrawTimer(false);
            }
        }
    }

    public void setSampleInterval(double value) {
        if (config != null) {
            if (config.sampleInterval != value) {
                config.sampleInterval = value;
                startSampleTimer(false);
            }
        }
    }

    public void setTimespan(int value) {
        if (config != null) {
            if (config.timespan != value) {
                config.timespan = value;
                plotPanel.setDurationMillis(value * 1000);
            }
        }
    }

    public void setNumSamples(int value) {
        if (config != null) {
            if (config.numSamples != value) {
                config.numSamples = value;
                for (int i = 0; i < plotPanel.getNumberOfSeries(); i++) {
                    plotPanel.setMaximumItemCount(i, value);
                }
            }
        }
    }

    public void addChannel(int index, String channelName, boolean enabled, boolean log,
            int precision, double min, double max, String units, String desc) {
        Config config = App.getConfig();
        if (config != null) {
            if ((index >= 0) && (index <= config.getNumberCurves())) {
                if (isRunning() && (index < config.getNumberCurves())) {
                    stop();
                }
                if (config.getNumberCurves() >= Config.MAX_NUMBER_PLOTS) {
                    throw new IllegalStateException("Maximum number of plots reached: " + Config.MAX_NUMBER_PLOTS);
                }
                Config.Curve c = config.insertCurve(index);
                if (c == null) {
                    throw new IllegalArgumentException("Invalid channel index: " + index);
                }
                c.name = channelName;
                c.plotStatus = enabled;
                c.scale = log ? Config.Scale.logarithmic : Config.Scale.linear;
                c.precision = precision;
                c.min = min;
                c.max = max;
                c.units = units;
                c.comment = desc;
                if (!isRunning()) {
                    start();
                } else {
                    addSeries(c, config.colors[index].toColor(), index);
                    setActive(plotPanel.getPlotSeries(index));
                }                
            }
        }        
    }

    public void removeChannel(int index) {
        Config config = App.getConfig();
        if (config != null) {
            if ((index >= 0) && (index < config.getNumberCurves())) {
                if (((index < config.getNumberCurves() - 1)) || (config.getNumberCurves() == 1)) {
                    stop();
                } else {
                    removeSeries(index);
                }
                config.removeCurve(index);

                if (!isRunning() && (config.getNumberCurves() > 0)) {
                    start();
                }
            }
        }
    }
    

    /**
     * This method is called from within the constructor to initialize the form.
     * WARNING: Do NOT modify this code. The content of this method is always
     * regenerated by the Form Editor.
     */
    @SuppressWarnings("unchecked")
    // <editor-fold defaultstate="collapsed" desc="Generated Code">//GEN-BEGIN:initComponents
    private void initComponents() {

        panelMain = new javax.swing.JPanel();
        panelSeriesSet = new ch.psi.jstriptool.SeriesSetPanel();
        plotPanel = new ch.psi.jstriptool.PlotPanel();

        setPreferredSize(new java.awt.Dimension(600, 400));
        setLayout(new java.awt.BorderLayout());

        panelMain.setPreferredSize(new java.awt.Dimension(828, 100));

        javax.swing.GroupLayout panelSeriesSetLayout = new javax.swing.GroupLayout(panelSeriesSet);
        panelSeriesSet.setLayout(panelSeriesSetLayout);
        panelSeriesSetLayout.setHorizontalGroup(
            panelSeriesSetLayout.createParallelGroup(javax.swing.GroupLayout.Alignment.LEADING)
            .addGap(0, 301, Short.MAX_VALUE)
        );
        panelSeriesSetLayout.setVerticalGroup(
            panelSeriesSetLayout.createParallelGroup(javax.swing.GroupLayout.Alignment.LEADING)
            .addGap(0, 0, Short.MAX_VALUE)
        );

        plotPanel.setPreferredSize(new java.awt.Dimension(300, 100));

        javax.swing.GroupLayout panelMainLayout = new javax.swing.GroupLayout(panelMain);
        panelMain.setLayout(panelMainLayout);
        panelMainLayout.setHorizontalGroup(
            panelMainLayout.createParallelGroup(javax.swing.GroupLayout.Alignment.LEADING)
            .addGroup(panelMainLayout.createSequentialGroup()
                .addGap(0, 0, 0)
                .addComponent(plotPanel, javax.swing.GroupLayout.DEFAULT_SIZE, 283, Short.MAX_VALUE)
                .addGap(0, 0, 0)
                .addComponent(panelSeriesSet, javax.swing.GroupLayout.PREFERRED_SIZE, javax.swing.GroupLayout.DEFAULT_SIZE, javax.swing.GroupLayout.PREFERRED_SIZE))
        );
        panelMainLayout.setVerticalGroup(
            panelMainLayout.createParallelGroup(javax.swing.GroupLayout.Alignment.LEADING)
            .addGroup(panelMainLayout.createSequentialGroup()
                .addGap(0, 0, 0)
                .addGroup(panelMainLayout.createParallelGroup(javax.swing.GroupLayout.Alignment.LEADING)
                    .addComponent(plotPanel, javax.swing.GroupLayout.DEFAULT_SIZE, 409, Short.MAX_VALUE)
                    .addComponent(panelSeriesSet, javax.swing.GroupLayout.Alignment.TRAILING, javax.swing.GroupLayout.DEFAULT_SIZE, javax.swing.GroupLayout.DEFAULT_SIZE, Short.MAX_VALUE))
                .addGap(0, 0, 0))
        );

        add(panelMain, java.awt.BorderLayout.CENTER);
    }// </editor-fold>//GEN-END:initComponents


    // Variables declaration - do not modify//GEN-BEGIN:variables
    private javax.swing.JPanel panelMain;
    private ch.psi.jstriptool.SeriesSetPanel panelSeriesSet;
    private ch.psi.jstriptool.PlotPanel plotPanel;
    // End of variables declaration//GEN-END:variables
}
