package ch.psi.jstriptool;

import ch.psi.jstriptool.App.Protocol;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import org.junit.After;
import org.junit.Before;
import org.junit.Test;

import static org.junit.Assert.*;

public class ChannelTest {

    @Before
    public void setUp() {
        TestSupport.resetGlobals();
    }

    @After
    public void tearDown() {
        TestSupport.resetGlobals();
    }

    // ---------------------------------------------------------------- name / protocol parsing

    @Test
    public void protocolPrefixIsStrippedFromName() {
        assertEquals("A:B", Channel.getChannelName("pva://A:B"));
        assertEquals("A:B", Channel.getChannelName("ca://A:B"));
        assertEquals("A:B", Channel.getChannelName("A:B"));
        assertEquals("X", Channel.getChannelName("foo://X"));
    }

    @Test
    public void nullNameIsTolerated() {
        assertNull(Channel.getChannelName(null));
    }

    @Test
    public void protocolIsTakenFromPrefix() {
        assertEquals(Protocol.PVA, Channel.getChannelProtocol("pva://A"));
        assertEquals(Protocol.CA, Channel.getChannelProtocol("ca://A"));
        assertEquals(Protocol.PVA, Channel.getChannelProtocol("PVA://A"));
    }

    @Test
    public void protocolFallsBackToDefault() {
        App.defaultProtocol = Protocol.PVA;
        assertEquals(Protocol.PVA, Channel.getChannelProtocol("A"));
        assertEquals(Protocol.PVA, Channel.getChannelProtocol("foo://A"));
        App.defaultProtocol = Protocol.CA;
        assertEquals(Protocol.CA, Channel.getChannelProtocol("A"));
    }

    @Test
    public void nullChannelProtocolFallsBackToDefault() {
        assertEquals(App.defaultProtocol, Channel.getChannelProtocol(null));
    }

    // ---------------------------------------------------------------- channel without a backing client

    @Test
    public void emptyNameCreatesInertChannel() throws Exception {
        App.simulated = true;
        try (Channel ch = new Channel("")) {
            assertNull(ch.channel);
            assertFalse(ch.isConnected());
            ch.waitConnected(); // must not block or throw
            assertTrue(ch.readValue().invalid());
            assertEquals(ChannelMetadata.empty(), ch.metadata());
        }
    }

    @Test
    public void getAsyncFailsWhenChannelWasNotCreated() throws Exception {
        App.simulated = true;
        try (Channel ch = new Channel("")) {
            try {
                ch.getAsync().get(1, TimeUnit.SECONDS);
                fail("expected failure");
            } catch (ExecutionException ex) {
                assertTrue(ex.getCause() instanceof IllegalStateException);
            }
        }
    }

    @Test
    public void readMetadataOfUnreachableChannelIsEmpty() {
        App.simulated = true;
        assertEquals(ChannelMetadata.empty(), Channel.readMetadata("ANY:PV"));
    }

    @Test
    public void closeIsIdempotentWithoutChannel() {
        App.simulated = true;
        Channel ch = new Channel("");
        ch.close();
        ch.close();
    }
}