package com.dyrnq.cdc.sink.jdbc;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.PreparedStatement;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A prepared statement that records the values that are bound to it.
 *
 * <p>It is a dynamic proxy: the tests of the binding do not need a database, they only need to
 * know which value was bound to which parameter (and with which JDBC type).
 */
final class RecordingStatement implements InvocationHandler {

    private final Map<Integer, Object> values = new LinkedHashMap<>();

    private final Map<Integer, Integer> types = new LinkedHashMap<>();

    /**
     * @return the statement
     */
    PreparedStatement statement() {
        return (PreparedStatement) Proxy.newProxyInstance(
                RecordingStatement.class.getClassLoader(), new Class<?>[] {PreparedStatement.class}, this);
    }

    /**
     * @param index the index of the parameter
     * @return the value that was bound to the parameter
     */
    Object value(int index) {
        return values.get(index);
    }

    /**
     * @param index the index of the parameter
     * @return the JDBC type that was bound to the parameter, {@code null} when there was none
     */
    Integer type(int index) {
        return types.get(index);
    }

    @Override
    public Object invoke(Object proxy, Method method, Object[] args) {
        String name = method.getName();
        if ("setNull".equals(name) && args.length == 2) {
            values.put((Integer) args[0], null);
            types.put((Integer) args[0], (Integer) args[1]);
            return null;
        }
        if (name.startsWith("set") && args.length >= 2 && args[0] instanceof Integer index) {
            values.put(index, args[1]);
            if (args.length >= 3 && args[2] instanceof Integer sqlType) {
                types.put(index, sqlType);
            }
            return null;
        }
        switch (name) {
            case "toString":
                return "recording";
            case "hashCode":
                return System.identityHashCode(proxy);
            case "equals":
                return proxy == args[0];
            default:
                return null;
        }
    }
}
