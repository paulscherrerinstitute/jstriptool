package ch.psi.jstriptool;

import ch.psi.jstriptool.SwingUtils.OptionResult;
import ch.psi.jstriptool.SwingUtils.OptionType;
import java.awt.Dimension;
import java.awt.event.WindowAdapter;
import java.awt.event.WindowListener;
import java.io.BufferedReader;
import java.io.File;
import java.io.FileInputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.InputStreamReader;
import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.List;
import java.util.Properties;
import java.util.concurrent.CountDownLatch;
import java.util.jar.Attributes;
import java.util.jar.JarInputStream;
import java.util.jar.Manifest;
import java.util.logging.ConsoleHandler;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import javax.swing.JFrame;
import javax.swing.SwingUtilities;
import javax.swing.UIManager;
import static javax.swing.WindowConstants.DO_NOTHING_ON_CLOSE;
import static javax.swing.WindowConstants.HIDE_ON_CLOSE;
import org.epics.ca.impl.ProtocolConfiguration;

/**
 *
 */
public class App {

    public enum LookAndFeel {
        NIMBUS,
        DARK,
        METAL,
        SYSTEM
    }
    
    
    public enum Protocol {
        CA,
        PVA
    }
    
    public enum TimeMode {
        ALIGNED,  // Local timestamps, complete records
        SPARSE,   // Local timestamps, changed values only
        IOC;      // IOC timestamps, naturally sparse
        
        public boolean isSparse(){
            return this!=ALIGNED;
        }
        public boolean isLocalTime(){
            return this!=IOC;
        }
        public boolean isIocTime(){
            return this==IOC;
        }
    }    
    
    private static final Logger ROOT_LOGGER = Logger.getLogger("ch.psi");
        

    private static String[] arguments;
    private static Properties caProperties;
    private static List<String> path = new ArrayList<>();
    static Config defaultConfig;
    static boolean simulated;
    static volatile Protocol defaultProtocol = Protocol.CA;
    static volatile TimeMode timeMode = TimeMode.ALIGNED;    
    static int timeout = 1000;

    //Arguments
    static public String[] getArguments() {
        return arguments;
    }

    static public Properties getCaProperties() {
        return caProperties;
    }

    /**
     * Returns the command line argument value for a given key, if present. If
     * not defined returns null. If defined multiple times then returns the
     * latest.
     */
    static public String getArgumentValue(String name) {
        var values = getArgumentValues(name);
        int entries = values.size();
        if (entries <= 0) {
            return null;
        }
        return values.get(entries - 1);
    }

    /**
     * Returns true if argument value is set and not empty
     */
    static public boolean isArgumentDefined(String name) {
        return ((getArgumentValue(name) != null) && (getArgumentValue(name).length() > 0));
    }

    /**
     * Returns the command line argument values for a given key. If key is no
     * present then returns an empty list.
     */
    static public List<String> getArgumentValues(String name) {
        var argumentValues = new ArrayList<String>();
        for (String arg : arguments) {
            if (arg.startsWith("-")) {
                arg = arg.substring(1);
            }
            String[] tokens = arg.split("=", 2);
            if ((tokens.length == 2) && (tokens[0].equals(name))) {
                String ret = tokens[1].trim();
                if (ret.length() >= 1) {
                    argumentValues.add(ret);
                }
            }
        }
        return argumentValues;
    }

    static public boolean hasArgument(String name) {
        if (arguments != null) {
            for (String arg : arguments) {
                if (arg.startsWith("-")) {
                    arg = arg.substring(1);
                }
                if (arg.equals(name)) {
                    return true;
                }
                String[] tokens = arg.split("=", 2);
                if ((tokens.length == 2) && (tokens[0].equals(name))) {
                    return true;
                }
            }
        }
        return false;
    }

    static ConfigFrame configFrame;
    static GraphFrame graphFrame;

    public static Config getConfig() {
        if (configFrame==null){
            return null;
        }        
        return configFrame.getConfig();
    }
    
    public static ConfigPanel getConfigPanel() {
        if (configFrame==null){
            return null;
        }        
        return configFrame.getConfigPanel();
    }
    
    public static PlotPanel getPlotPanel() {
        if (graphFrame==null) {
            return null;
        }
        return graphFrame.getPlotPanel();
    }    

    public static GraphPanel getGraphPanel() {
        if (graphFrame==null) {
            return null;
        }
        return graphFrame.getGraphPanel();
    }        

    public static Config getDefaultConfig() {
        return defaultConfig;
    }

    public static File getJarFile() throws URISyntaxException {
        var location = App.class.getProtectionDomain().getCodeSource().getLocation();
        return Paths.get(location.toURI()).toFile();
    }

    public static String getApplicationVersion() {
        try (JarInputStream jarStream = new JarInputStream(new FileInputStream(getJarFile()))){            
            Manifest manifest = jarStream.getManifest();
            Attributes attr = manifest.getMainAttributes();
            String version = attr.getValue("Implementation-Version");
            String buildTime = attr.getValue("Build-Time");
            return version + " (build " + buildTime + ")";
        } catch (Exception ex) {
            return null;
        }
    }

    static String expandUserHome(String folder) {
        if (folder == null) {
            return null;
        }
        return folder.replaceFirst("^~(?=/|$)", Matcher.quoteReplacement(System.getProperty("user.home")));
    }

    public static boolean isBlocking() {
        return App.hasArgument("sync");
    }

    public static boolean isDebug() {
        return App.hasArgument("debug");
    }
    
    public static boolean isAntiAliasing() {
        return hasArgument("anti_aliasing") || hasArgument("aa");
    }
    
    public static boolean isMarkersVisible() {
        return hasArgument("markers");
    }

    public static File resolveFile(String name) throws FileNotFoundException {
        name = name.trim();
        File file = new File(expandUserHome(name));
        if (file.exists()) {
            return file;
        }
        for (String folder : path) {
            file = Paths.get(folder.trim(), name).toFile();
            if (file.exists()) {
                return file;
            }
        }

        throw new FileNotFoundException(name);
    }

    public static String getHome() {
        String userHome = String.valueOf(System.getProperty("user.home"));
        String home = getArgumentValue("home");
        if (home != null) {
            try {
                return new File(expandUserHome(home.trim())).getCanonicalPath();
            } catch (IOException ex) {
                Logger.getLogger(App.class.getName()).log(Level.SEVERE, null, ex);
            }
        }
        return userHome;
    }

    public static boolean isSimulated() {
        return simulated;
    }

    public static boolean isMac() {
        return System.getProperty("os.name").toLowerCase().contains("mac");
    }

    static void printStartupMessage() {
        System.out.println("JStripTool");
        String version = getApplicationVersion();
        if (version != null) {
            System.out.println("Version " + version);
        }
        System.out.println("\n");
    }

    enum PvaArgument {
        EPICS_PVA_ADDR_LIST,
        EPICS_PVA_AUTO_ADDR_LIST,
        EPICS_PVA_NAME_SERVERS,
        EPICS_PVA_SERVER_PORT,
        EPICS_PVAS_TLS_PORT,
        EPICS_PVAS_INTF_ADDR_LIST,
        EPICS_PVA_BROADCAST_PORT,
        EPICS_PVAS_BROADCAST_PORT,
        EPICS_PVA_CONN_TMO,
        EPICS_PVA_TCP_SOCKET_TMO,
        EPICS_PVA_MAX_ARRAY_FORMATTING,
        EPICS_PVAS_TLS_KEYCHAIN
    }

    static void printHelpMessage() {
        System.out.println("Usage: jstriptool [-arg[=value]] filename");
        System.out.println("Arguments: ");
        System.out.println("\t-l\t\tProvide channel list instead of fileneme: \"[CHANNEL 1] [CHANNEL 2] ...\"");
        System.out.println("\t-h\t\tPrint this help message");
        System.out.println("\t-config\t\tShow config dialog even if filename is provided");
        System.out.println("\t-home=<dir>\tSet home folder");
        System.out.println("\t-default=<dir>\tSet default configuration file");
        System.out.println("\t-cli  \t\tStarts the CLI");
        System.out.println("\t-xrm=\"...\"\tSet graphical resources in the format: <name>:<value>");
        System.out.println("\t-cmd=\"...\"\tList of commands for changing the plot configuration (';' separated):");
        System.out.println("\t\t\t  add <channel>                    (add a plot)");
        System.out.println("\t\t\t  del <channel or index>           (remove a plot)");
        System.out.println("\t\t\t  min <channel or index> <value>   (set plot minimum value)");
        System.out.println("\t\t\t  max <channel or index> <value>   (set plot maximum value)");
        System.out.println("\t\t\t  range <channel or index> <range> (set plot range)");
        System.out.println("\t\t\t  log <channel or index> <value>   (set plot logarithmic/linear)");
        System.out.println("\t\t\t  color <channel or index> <color> (set plot color)");
        System.out.println("\t\t\t  span <time in seconds>           (set plot time span)");
        System.out.println("\t\t\t  poll <time in seconds>           (set channel update interval - 0 for monitored)");
        System.out.println("\t\t\t  redraw <time in seconds>         (set plot redraw interval)");
        System.out.println("\t\t\t  quit                             (quit application)");
        System.out.println("\t\t\tCommands can be entered in the CLI using the same format");
        System.out.println("\nEPICS CA arguments: ");
        for (ProtocolConfiguration.PropertyNames option : ProtocolConfiguration.PropertyNames.values()) {
            System.out.println("\t-" + option.toString() + "=<value>");
        }
        System.out.println("\nEPICS PVA arguments: ");
        for (PvaArgument option : PvaArgument.values()) {
            System.out.println("\t-" + option.toString() + "=<value>");
        }
        
        System.out.println("\nEnvironment variables: ");
        System.out.println("\tSTRIP_SITE_DEFAULTS");
        System.out.println("\tSTRIP_FILE_SEARCH_PATH");     
        
        System.out.println("\nAditional properties: ");        
        System.out.println("\t-protocol=<name>\tSupported values: ca or pva - default: " + defaultProtocol.toString().toLowerCase());
        System.out.println("\t-time_mode=<mode>  \tTime mode: aligned, sparse or ioc - default: " + timeMode.toString().toLowerCase());
        System.out.println("\t-markers\t\tEnable plot markers by default (higher CPU usage)");
        System.out.println("\t-anti_aliasing\t\tEnabling anti-aliasing smooths the plot (higher CPU usage)");
        System.out.println("\t-timeout=<value>\tTimeout in milliseconds - default: " + timeout);
        System.out.println("\t-laf=<name>\t\tSupported values: nimbus, metal, dark or system");
        System.out.println("\t-log_level=<level>\tSet the console logging level");
        System.out.println("\t-debug\t\t\tPrint debug information");        
        System.out.println("\t-hide_invalid\t\tDo not display invalid values");
    }

    public static void main(String args[]) throws Exception {        
        arguments = args;
        final CountDownLatch startLock = new CountDownLatch(1);
        printStartupMessage();
        if (hasArgument("h")) {
            printHelpMessage();
            System.exit(0);
        };

        // Otherwise org.epics:ca on Java 21 uses IPv6
        if (!hasArgument("ipv6")) {
            System.setProperty("java.net.preferIPv4Stack", "true");
            System.setProperty("EPICS_PVA_ENABLE_IPV6", "false");
        }

        //Console log level is warning, unless otherwise specified
        
        System.setProperty("java.util.logging.SimpleFormatter.format", "%1$tF %1$tT %4$s %3$s - %5$s%6$s%n");
        
        Level level = Level.WARNING;
        for (String arg : new String[]{"log_level", "clog"}){
            if (hasArgument(arg)){
                try {
                    level = Level.parse(getArgumentValue(arg));
                    break;
                } catch (Exception ex) {
                    Logger.getLogger(App.class.getName()).log(Level.WARNING, () -> "Error parsing argument " + arg + ": " + ex);
                }
            }
        }
        setLogLevel(level);
        
        try {
            String val = getArgumentValue("protocol");
            if (val != null) { 
                defaultProtocol = Protocol.valueOf(val.toUpperCase());
            }
        } catch (Exception ex) {
            Logger.getLogger(App.class.getName()).warning(() -> "Error parsing argument protocol: " + ex);
        }

        try {
            String val = getArgumentValue("time_mode");
            if (val != null) {
                timeMode = TimeMode.valueOf(val.toUpperCase());
            }
        } catch (Exception ex) {
            Logger.getLogger(App.class.getName()).warning(() -> "Error parsing argument time_mode: " + ex);
        }
               
        try {
            String val = getArgumentValue("timeout");
            if (val != null) {
                timeout = Integer.parseInt(val);
            }
        } catch (Exception ex) {
            Logger.getLogger(App.class.getName()).warning(() -> "Error parsing argument timeout: " + ex);
        }

        caProperties = new Properties();
        for (ProtocolConfiguration.PropertyNames arg : ProtocolConfiguration.PropertyNames.values()) {
            String val = getArgumentValue(arg.toString());
            if (val != null) {
                caProperties.setProperty(arg.toString(), val);
            }
        }

        for (PvaArgument arg : PvaArgument.values()) {
            String val = getArgumentValue(arg.toString());
            if (val != null) {
                System.setProperty(arg.toString(), val);
            }
        }

        if (isDebug()) {
            caProperties.setProperty("CA_DEBUG", "1");
        }

        //Split ignoting quotes
        String lastArg = null;
        if (args.length > 0) {
            String[] tokens = String.join(" ", args).split(" (?=(?:[^\"]*\"[^\"]*\")*[^\"]*$)", -1);
            lastArg = tokens[tokens.length - 1].trim();
            if ((lastArg.length() > 1) && (lastArg.startsWith("\"")) && (lastArg.endsWith("\""))) {
                //On macos the command line splits entries in quotes containing spaces
                lastArg = lastArg.substring(1, lastArg.length() - 1);
            } else {
                //On linux not, and the quotes are removed
                lastArg = args[args.length - 1].trim();
            }
        }

        boolean isChannelList = hasArgument("l");
        String startup = (lastArg != null)
                && (!lastArg.isEmpty() || isChannelList)
                && !lastArg.startsWith("-")
                && !lastArg.startsWith("#")
                ? lastArg : null;

        String startupFile = isChannelList ? null : startup;
        String[] startupChannels = (isChannelList && (startup != null)) ? startup.split(" ") : null;

        initLookAndFeel();
        String laf = getArgumentValue("laf");
        if (laf != null) {
            setLookAndFeel(laf);
        }

        if (isBlocking()) {
            System.out.println("Blocking mode");
        }
        if (!hasArgument("noraise")) {
            PlotPanel.setBringSelectedToTheTop(true);            
        }               

        if (hasArgument("hide_invalid")) {
            ChannelValue.hideInvalid = true;            
        }               
                
        
        simulated = hasArgument("simulated");

        if (isDebug()) {
            System.out.println("Home folder: " + getHome());
            System.out.println("Startup: " + startup);
        }

        //Builds the search path
        path.add(".");
        path.add(expandUserHome("~"));
        for (String folder : getArgumentValues("home")) {
            path.add(expandUserHome(folder));
        }
        String searchPath = System.getenv("STRIP_FILE_SEARCH_PATH");
        if (searchPath != null) {
            for (String folder : searchPath.split(":")) {
                folder = folder.trim();
                if (!folder.isEmpty()) {
                    path.add(folder);
                }
            }
        }

        //Loads default configuration
        String[] defaults = new String[]{getArgumentValue("default"), System.getenv("STRIP_SITE_DEFAULTS")};
        for (String filename : defaults) {
            if (filename != null) {
                File defaultConfigFile = new File(expandUserHome(filename));
                if (defaultConfigFile.exists()) {
                    System.out.println("Default file: " + filename);
                    try{
                        defaultConfig = new Config();
                        defaultConfig.open(defaultConfigFile);
                    } catch (IOException ex){      
                        System.out.println("Error opening defaults file - " + defaultConfigFile + ": " + ex);                        
                    }
                    break;
                } else {
                    System.out.println("Default file not found: " + filename);
                }
            }
        }

        //Checks resources
        int frameWidth = 0;
        int frameHeight = 0;
        for (String resource : getArgumentValues("xrm")) {
            try {
                if (resource.contains(":")) {
                    String name = resource.substring(0, resource.indexOf(":"));
                    String value = resource.substring(resource.indexOf(":") + 1);
                    switch (name) {
                        case "StripTool.StripGraph.width":
                            frameWidth = Integer.valueOf(value);
                            break;
                        case "StripTool.StripGraph.height":
                            frameHeight = Integer.valueOf(value);
                            break;
                    }
                    System.out.println("Resource: " + name + " = " + value);
                }
            } catch (Exception ex) {
                ex.printStackTrace();
            }
        }
        Dimension frameSize = new Dimension(frameWidth, frameHeight);

        java.awt.EventQueue.invokeLater(new Runnable() {
            public void run() {
                try {
                    graphFrame = new GraphFrame();
                    configFrame = new ConfigFrame();

                    WindowListener windowListener = new WindowAdapter() {
                        @Override
                        public void windowClosing(java.awt.event.WindowEvent e) {
                            JFrame other = ((JFrame) e.getWindow()) == graphFrame ? configFrame : graphFrame;
                            if (!other.isShowing()) {
                                if (SwingUtils.showOption(e.getWindow(), "Close",
                                        "Do you want to close the application?", OptionType.YesNo) == OptionResult.Yes) {
                                    System.exit(0);
                                } else {
                                    ((JFrame) e.getWindow()).setDefaultCloseOperation(DO_NOTHING_ON_CLOSE);
                                }
                            } else {
                                ((JFrame) e.getWindow()).setDefaultCloseOperation(HIDE_ON_CLOSE);
                            }
                        }
                    };
                    graphFrame.addWindowListener(windowListener);
                    configFrame.addWindowListener(windowListener);

                    if (frameSize.width > 0) {
                        graphFrame.setSize(new Dimension(frameSize.width, graphFrame.getHeight()));
                    }
                    if (frameSize.height > 0) {
                        graphFrame.setSize(new Dimension(graphFrame.getWidth(), frameSize.height));
                    }

                    boolean forceConfig = hasArgument("config");
                    if (startup != null) {
                        graphFrame.setVisible(true);
                        try {
                            if (startupFile != null) {
                                configFrame.open(resolveFile(startupFile));
                            } else if (startupChannels != null) {
                                configFrame.load(startupChannels);
                            }
                        } catch (Exception ex) {
                            Logger.getLogger(App.class.getName()).log(Level.SEVERE, null, ex);
                            if (startupFile != null) {
                                forceConfig = true;
                            }
                        }
                    } else if (startupChannels != null) {

                    }

                    if ((forceConfig) || (startup == null)) {
                        configFrame.setVisible(true);
                        configFrame.setLocationRelativeTo(null);
                    }
                } catch (Throwable t) {
                    Logger.getLogger(App.class.getName()).log(Level.SEVERE, "Startup failed", t);
                } finally {
                    startLock.countDown();
                }
            }
        });

        startLock.await();

        // Serial, on the main thread. Blocking work (metadata reads) stays off the EDT;
        // each statement marshals only its Swing part through onEdt().
        if (isChannelList) {
            ConfigPanel panel = getConfigPanel();
            if (panel != null) {
                panel.awaitMetadata(5000);          // -l: let the asynchronous metadata land first
            }
        }

        for (String cmd : getArgumentValues("cmd")) {
            for (String statement : cmd.split(";")) {
                statement = statement.trim();
                if (!statement.isBlank()) {
                    try {
                        System.out.println("Executing command: " + statement);
                        executeStatement(statement);
                    } catch (Exception ex) {
                        Logger.getLogger(App.class.getName()).log(Level.SEVERE, "Command failed: " + statement, ex);
                    }
                }
            }
        }
        
        if (hasArgument("cli")) {
            //Run console        
            String cursor = "> ";
            try (BufferedReader reader = new BufferedReader(new InputStreamReader(System.in))) {
                while (true) {
                    System.out.print(cursor);
                    String line = null;
                    try {
                        line = reader.readLine();
                    } catch (IOException ex) {
                    }
                    if (line == null) {
                        break;
                    }
                    try {
                        Object ret = executeStatement(line);        // no invokeAndWait wrapper
                        if (ret != null) System.out.println(ret);
                    } catch (Exception ex) {
                        ex.printStackTrace();
                    }
                }
            }
        }

        Logger.getLogger(App.class.getName()).info("Application initialized");
    }
    
    static <T> T onEdt(java.util.concurrent.Callable<T> task) throws Exception {
        if (SwingUtilities.isEventDispatchThread()) return task.call();
        var result = new java.util.concurrent.atomic.AtomicReference<T>();
        var error = new java.util.concurrent.atomic.AtomicReference<Exception>();
        SwingUtilities.invokeAndWait(() -> {
            try { result.set(task.call()); } catch (Exception e) { error.set(e); }
        });
        if (error.get() != null) throw error.get();
        return result.get();
    }    

    static Object executeStatement(String statement) throws Exception {
        statement = statement.trim();
        if (!statement.isBlank()) {
            String[] tokens = statement.split(" ");
            String op = tokens[0];
            ConfigPanel configPanel = getConfigPanel();
            switch (op) {
                case "add":
                    ChannelMetadata md = Channel.readMetadata(tokens[1]);    
                    return onEdt(() -> { configPanel.addChannel(tokens[1], md); return "Ok"; });                    
                case "del":
                    return onEdt(() -> { configPanel.removeChannel(configPanel.getIndex(tokens[1])); return "Ok"; });
                case "range":
                    return onEdt(() -> { configPanel.setChannelRange(configPanel.getIndex(tokens[1]), Double.valueOf(tokens[2]),Double.valueOf(tokens[3])); return "Ok"; });
                case "min":
                    return onEdt(() -> { configPanel.setChannelMin(configPanel.getIndex(tokens[1]), Double.valueOf(tokens[2])); return "Ok"; });
                case "max":
                    return onEdt(() -> { configPanel.setChannelMax(configPanel.getIndex(tokens[1]), Double.valueOf(tokens[2])); return "Ok"; });
                case "log":
                    return onEdt(() -> { configPanel.setChannelLog(configPanel.getIndex(tokens[1]), Boolean.valueOf(tokens[2])); return "Ok"; });
                case "color":
                    return onEdt(() -> { configPanel.setChannelColor(configPanel.getIndex(tokens[1]), tokens[2]); return "Ok"; });
                case "span":
                    return onEdt(() -> { configPanel.setTimespan(Integer.valueOf(tokens[1])); return "Ok"; });
                case "poll":
                    return onEdt(() -> { configPanel.setSampleInterval(Double.valueOf(tokens[1])); return "Ok"; });
                case "redraw":
                    return onEdt(() -> { configPanel.setRedrawInterval(Double.valueOf(tokens[1])); return "Ok"; });
                case "channels":
                    return onEdt(() -> String.join("\n", configPanel.getConfig().getCurvesNames().toArray(new String[0])));
                case "indexes":
                    return onEdt(() -> configPanel.getConfig().getCurvesIndexes().stream()
                            .map(String::valueOf).collect(java.util.stream.Collectors.joining("\n")));
                case "quit":
                    System.exit(0);
                default:
                    return "Invalid command";
            }
        }
        return null;
    }
    
    static Level logLevel;
    public static void setLogLevel(Level level){
        logLevel = level;
        for (Handler handler : Logger.getLogger("").getHandlers()) {
            if (handler instanceof ConsoleHandler) {
                handler.setLevel(level);
            }
        }
        ROOT_LOGGER.setLevel(level);
        if (!System.getProperties().containsKey("CA_LIBRARY_LOG_LEVEL")) {
            System.getProperties().put("CA_LIBRARY_LOG_LEVEL", level.toString());
        }
        if (!System.getProperties().containsKey("CA_REPEATER_LOG_LEVEL")) {
            System.getProperties().put("CA_REPEATER_LOG_LEVEL", level.toString());
        }        
    }
    
    
    static final String DARK_LOOK_AND_FEEL = "com.formdev.flatlaf.FlatDarculaLaf";

    public static boolean isDarkLookAndFeel() {
        return UIManager.getLookAndFeel().getClass().getName().equals(DARK_LOOK_AND_FEEL);
    }
 
    public static void setLookAndFeel(LookAndFeel laf){    
        setLookAndFeel(laf.toString().toLowerCase());
    }
        
    static String lookAndFeel;
    
    public static void setLookAndFeel(String laf){    
        try{
            switch (laf) {
                case "nimbus":
                    for (UIManager.LookAndFeelInfo info : UIManager.getInstalledLookAndFeels()) {
                        if ("Nimbus".equals(info.getName())) {
                            UIManager.setLookAndFeel(info.getClassName());
                            break;
                        }
                    }
                    break;
                case "dark":
                    UIManager.setLookAndFeel(DARK_LOOK_AND_FEEL);
                    break;
                case "metal":
                    UIManager.setLookAndFeel(UIManager.getCrossPlatformLookAndFeelClassName());
                    break;
                case "system":
                    UIManager.setLookAndFeel(UIManager.getSystemLookAndFeelClassName());
                    break;
                default:
                    UIManager.setLookAndFeel(laf);
                    break;
            }
            lookAndFeel = laf;
        } catch (Exception ex) {                    
            Logger.getLogger(App.class.getName()).log(Level.WARNING, () -> "Error seting look and feel " + laf + ": " + ex);                    
        }
    }    
    
    private static void initLookAndFeel(){    
        lookAndFeel = UIManager.getLookAndFeel().getClass().getName();
        if (lookAndFeel.contains("Nimbus")){
            lookAndFeel = "nimbus";
        } else if (lookAndFeel.equals(DARK_LOOK_AND_FEEL)){
            lookAndFeel = "dark";
        } else if (lookAndFeel.equals(UIManager.getCrossPlatformLookAndFeelClassName())){
            lookAndFeel = "metal";
        } else if (lookAndFeel.equals(UIManager.getSystemLookAndFeelClassName())) {
            lookAndFeel = "system";
        }
    }
}
