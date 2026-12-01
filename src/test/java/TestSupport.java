package ch.psi.jstriptool;

import java.lang.reflect.Field;
import java.util.Map;
import org.mockito.Mockito;

/**
 * Shared helpers: reset of global static state and a small stub factory
 * (Mockito based, so it works for concrete generic classes such as
 * org.epics.ca.data.Graphic and org.epics.ca.data.Timestamped).
 */
final class TestSupport {

    private TestSupport() {
    }

    static void setArguments(String... args) {
        try {
            Field f = App.class.getDeclaredField("arguments");
            f.setAccessible(true);
            f.set(null, args);
        } catch (ReflectiveOperationException ex) {
            throw new AssertionError(ex);
        }
    }

    static void resetGlobals() {
        setArguments(new String[0]);
        App.simulated = false;
        App.defaultProtocol = App.Protocol.CA;
        App.timeMode = App.TimeMode.ALIGNED;
        ChannelValue.hideInvalid = false;
    }

    /**
     * Creates a mock of an interface or class. Methods whose name is a key of 'values'
     * return that value (converted to the declared numeric return type); every other
     * method returns the Mockito default (null / 0 / false).
     */
    static <T> T stub(Class<T> type, Map<String, Object> values) {
        return Mockito.mock(type, invocation -> {
            String name = invocation.getMethod().getName();
            if (invocation.getArguments().length == 0 && values.containsKey(name)) {
                return convert(invocation.getMethod().getReturnType(), values.get(name));
            }
            return Mockito.RETURNS_DEFAULTS.answer(invocation);
        });
    }
    

    private static Object convert(Class<?> t, Object v) {
        if (v instanceof Number n) {
            if (t == short.class || t == Short.class) return n.shortValue();
            if (t == int.class || t == Integer.class) return n.intValue();
            if (t == long.class || t == Long.class) return n.longValue();
            if (t == float.class || t == Float.class) return n.floatValue();
            if (t == double.class || t == Double.class) return n.doubleValue();
            if (t == byte.class || t == Byte.class) return n.byteValue();
        }
        return v;
    }
}