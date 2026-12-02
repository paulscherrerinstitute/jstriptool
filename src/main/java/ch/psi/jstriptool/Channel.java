package ch.psi.jstriptool;

import ch.psi.jstriptool.App.Protocol;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.logging.Level;
import java.util.logging.Logger;
import org.epics.ca.Context;
import org.epics.ca.data.Graphic;
import org.epics.ca.data.Timestamped;
import org.epics.pva.client.ClientChannelListener;
import org.epics.pva.client.ClientChannelState;
import org.epics.pva.client.PVAChannel;
import org.epics.pva.client.PVAClient;

/**
 *
 */
public class Channel implements AutoCloseable {

    static PVAClient pva;
    private static final Object CLIENT_LOCK = new Object();

    public static PVAClient getPva() throws Exception {
        synchronized (CLIENT_LOCK) {
            if (!App.isSimulated()) {
                if (pva == null) {
                    Logger.getLogger(GraphFrame.class.getName()).fine("Creating EPICS PVA client");
                    pva = new PVAClient();
                }
            }
            return pva;
        }
    }

    static Context ca;

    public static Context getCa() {
        synchronized (CLIENT_LOCK) {
            if (!App.isSimulated()) {                
                if (ca == null) {
                    Logger.getLogger(GraphFrame.class.getName()).fine("Creating EPICS CA context");
                    ca = new Context(App.getCaProperties());
                }
            }
            return ca;
        }
    }

    public static void dispose() {
        synchronized (CLIENT_LOCK) {
            if (ca != null) {
                ca.close();
                Logger.getLogger(GraphFrame.class.getName()).fine("Closed EPICS CA context");
                ca = null;
            }
            if (pva != null) {
                pva.close();
                Logger.getLogger(GraphFrame.class.getName()).fine("Closed EPICS PVA client");
                pva = null;
            }
        }
    }

    public static ChannelMetadata readMetadata(String channelName) {
        try (Channel pv = new Channel(channelName)) {
            pv.waitConnected();
            return pv.metadata();
        } catch (Exception ex) {
            Logger.getLogger(GraphFrame.class.getName()).warning(() -> "Error reading metadata of " + channelName + ": " + ex);
            return ChannelMetadata.empty();
        }
    }
    
    final String name;
    final AutoCloseable channel;
    final Protocol protocol;
    CompletableFuture connectionFuture;
    private final AtomicBoolean connected = new AtomicBoolean();
    private volatile boolean ready;                 // set after 'channel' is assigned
    private volatile boolean closed;
    private volatile Consumer<ChannelValue> consumer;
    private AutoCloseable monitorHandle;     

    public Channel(String channelName) {
        name = getChannelName(channelName);
        protocol = getChannelProtocol(channelName);
        AutoCloseable ch = null;
        try {
            if ((name == null) || name.isEmpty()) {
                throw new Exception("Empty channel name");
            }

            if (protocol == Protocol.PVA) {
                var listener = new ClientChannelListener(){
                    @Override
                    public void channelStateChanged(PVAChannel c, ClientChannelState state) {
                        if (state == ClientChannelState.CONNECTED) {
                            connected(null);
                        } else {
                            disconnected();      // INIT, SEARCHING, FOUND, CLOSING, CLOSED
                        }
                    }                      
                };
                PVAChannel channel = getPva().getChannel(name,listener);                
                ch = channel;
            } else {
                org.epics.ca.Channel<Double> channel = getCa().createChannel(name, Double.class);                
                ch = channel;
            }
        } catch (Exception ex) {
            Logger.getLogger(GraphFrame.class.getName()).warning(() -> "Error creating channel " + name + ": " + ex);
        } 
        this.channel = ch;
        ready = true;  

        if (channel !=null) {
            if (channel instanceof PVAChannel c) {
                connectionFuture = c.connect().handle((ret, ex) -> {
                    connected(ex);
                    return ret;
                });                
            } else {            
                var c = (org.epics.ca.Channel<Double>)channel; 
                connectionFuture = c.connectAsync().handle((ret, ex) -> {
                    connected(ex);                        
                    return ret;
                });                              
                c.addConnectionListener((channel, state) -> {
                    if (state){
                        connected(null);                            
                    } else {
                        disconnected();                            
                    }
                });
            }                
        }
        Logger.getLogger(Channel.class.getName()).finer(() -> "Created channel: " + name);
    }

    private void connected(Throwable ex) {
        if (!ready || closed) return;
        if (ex != null) {
            Logger.getLogger(GraphFrame.class.getName()).warning(() -> "Error connecting to channel " + name + ": " + ex);
            return;
        }
        if (connected.compareAndSet(false, true)) {
            onConnected();
            subscribe();
        }
    }

    private void disconnected() {
        if (!closed && connected.compareAndSet(true, false)) {
            onDisconnected();
        }
    }   

    public void waitConnected() throws TimeoutException, InterruptedException, ExecutionException {
        if (connectionFuture != null) {
            connectionFuture.get(App.timeout, TimeUnit.MILLISECONDS);
        }
    }

    public boolean isConnected() {
        return connected.get();
    }

    public void setMonitor(Consumer<ChannelValue> consumer) {
        this.consumer = consumer;
        if (connected.get()) {
            subscribe();
        }
    }
    
    /** Idempotent: closes the previous subscription before creating the new one. */
    private synchronized void subscribe() {
        var cons = consumer;
        if ((cons == null) || closed) return;
        try {
            if (monitorHandle != null) {
                monitorHandle.close();
                monitorHandle = null;
            }
            if (channel instanceof PVAChannel ch) {
                monitorHandle = ch.subscribe("field(value,alarm,timeStamp)", (c, changed, overrun, structure) -> {
                    ChannelValue v = ChannelValue.fromPva(structure);
                    if (v != null) cons.accept(v);
                });
            } else if (channel instanceof org.epics.ca.Channel ch) {
                monitorHandle = ch.addMonitor(Timestamped.class, tv -> {
                    ChannelValue v = ChannelValue.fromCa((Timestamped) tv);
                    if (v != null) cons.accept(v);
                });
            }
        } catch (Exception ex) {
            Logger.getLogger(Channel.class.getName()).log(Level.SEVERE, (String) null, ex);            
        }
    }

    static Protocol getChannelProtocol(String channel) {
        if (channel!=null) {
            if (channel.contains("://")) {
                String protocol = channel.substring(0, channel.indexOf("://"));
                try {
                    return Protocol.valueOf(protocol.toUpperCase());
                } catch (Exception ex) {
                    Logger.getLogger(Channel.class.getName()).severe("Invalid protocol in channel: " + channel);
                }
            }
        }
        return App.defaultProtocol;
    }

    static String getChannelName(String channel) {
        if (channel!=null){
            if (channel.contains("://")) {
                return channel.substring(channel.indexOf("://") + 3, channel.length());
            }
        }
        return channel;
    }

    public ChannelValue readValue() {
        try {
            if (channel instanceof org.epics.ca.Channel ch) {
                ChannelValue value = ChannelValue.fromCa((Timestamped) ch.getAsync(Timestamped.class).get(App.timeout, TimeUnit.MILLISECONDS));
                if (value != null) {
                    return value;
                }
            } else if (channel instanceof PVAChannel ch) {
                ChannelValue value = ChannelValue.fromPva(ch.read("field(value,alarm,timeStamp)").get(App.timeout, TimeUnit.MILLISECONDS));
                if (value != null) {
                    return value;
                }
            }
        } catch (Exception ex) {
            Logger.getLogger(Channel.class.getName()).warning(() -> "Error reading channel " + channel + " value: " + ex);
        }
        return ChannelValue.empty();
    }

    public CompletableFuture<ChannelValue> getAsync() {
        try{
            if (channel == null) {
                return CompletableFuture.failedFuture(new IllegalStateException("Channel was not created: " + name));
            }
            if (channel instanceof org.epics.ca.Channel ch) {
                return ch.getAsync(Timestamped.class).thenApply(value -> {
                    return ChannelValue.fromCa((Timestamped) value);
                });
            } else if (channel instanceof PVAChannel ch) {
                return ch.read("field(value,alarm,timeStamp)").thenApply(value -> {
                    return ChannelValue.fromPva(value);
                });
            }
            return CompletableFuture.failedFuture(new IllegalArgumentException("Unsupported channel type: " + channel.getClass().getName()));
        } catch (Exception ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    public ChannelMetadata metadata() {
        try {
            if (channel instanceof org.epics.ca.Channel ch) {
                CompletableFuture<Graphic> future = ch.getAsync(Graphic.class);
                Graphic g = future.get(App.timeout, TimeUnit.MILLISECONDS);
                String desc = "";
                try (org.epics.ca.Channel<String> channelDesc = getCa().createChannel(ch.getName() + ".DESC", String.class)){
                    channelDesc.connectAsync().get(App.timeout, TimeUnit.MILLISECONDS);
                    desc = channelDesc.getAsync().get(App.timeout, TimeUnit.MILLISECONDS);
                }catch(Exception ex){
                    Logger.getLogger(Channel.class.getName()).fine(() -> "Error reading channel " + name + " description: " + ex);
                }
                return ChannelMetadata.fromCa(g, desc);
            } else if (channel instanceof PVAChannel ch) {                          
                ChannelMetadata ret =  ChannelMetadata.fromPva(ch.read("field(value,display)").get(App.timeout, TimeUnit.MILLISECONDS));
                if (ret==null){
                    throw new Exception("No display info in PVA structure");
                }
                return ret;
            }
        } catch (Exception ex) {
            Logger.getLogger(Channel.class.getName()).warning(() -> "Error reading channel " + name + " metadata: " + ex);
        }
        return ChannelMetadata.empty();
    }

    protected void onConnected() {
    }

    protected void onDisconnected() {
    }

    
    @Override
    public void close() {
        if (!closed) {
            try {
            Logger.getLogger(Channel.class.getName()).finer(() -> "Closed channel: " + name);
            closed = true;
            consumer = null;
            synchronized (this) {
                if (monitorHandle != null) {
                    try {
                        monitorHandle.close();
                    } catch (Exception ex) {
                        Logger.getLogger(Channel.class.getName()).fine(() -> "Error closing old monitor of " + name + ": " + ex);
                    }
                    monitorHandle = null;
                }
            }
            if (channel != null){
                channel.close();
            }
            } catch (Exception ex) {
                Logger.getLogger(Channel.class.getName()).log(Level.SEVERE, (String) null, ex);                
            }
        }
    }
}
