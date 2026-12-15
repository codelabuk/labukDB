package com.labuk.labukdb.core.execution;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

class UdfRegistryTest {

    @AfterEach
    void clear() {
        UdfRegistry.clear();
    }

    @Test
    void registerAndCall_roundTrips() {
        UdfRegistry.register("double_it", 1, args -> args[0] * 2);
        assertTrue(UdfRegistry.isRegistered("double_it"));
        assertEquals(1, UdfRegistry.arityOf("double_it"));
        assertEquals(10.0, UdfRegistry.call("double_it", new double[] {5}));
    }

    @Test
    void lookupIsCaseInsensitive() {
        UdfRegistry.register("Double_It", 1, args -> args[0] * 2);
        assertTrue(UdfRegistry.isRegistered("DOUBLE_IT"));
        assertTrue(UdfRegistry.isRegistered("double_it"));
        assertEquals(10.0, UdfRegistry.call("DOUBLE_IT", new double[] {5}));
    }

    @Test
    void unregisteredName_isRegisteredReturnsFalse() {
        assertFalse(UdfRegistry.isRegistered("nope"));
    }

    @Test
    void callingUnregisteredName_throwsClearError() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class, () -> UdfRegistry.call("nope", new double[0]));
        assertTrue(e.getMessage().contains("No UDF registered"), e.getMessage());
    }

    @Test
    void negativeArity_rejectedAtRegistration() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                () -> UdfRegistry.register("bad", -1, args -> 0.0));
        assertTrue(e.getMessage().contains("arity"), e.getMessage());
    }

    @Test
    void reservedAggregateName_rejectedAtRegistration() {
        for (String reserved : new String[] {"SUM", "sum", "COUNT", "MIN", "MAX", "AVG", "GROUPING", "GROUPING_ID"}) {
            IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
                    () -> UdfRegistry.register(reserved, 1, args -> args[0]));
            assertTrue(e.getMessage().contains("reserved"), e.getMessage());
        }
    }

    @Test
    void unregister_removesTheFunction() {
        UdfRegistry.register("double_it", 1, args -> args[0] * 2);
        UdfRegistry.unregister("double_it");
        assertFalse(UdfRegistry.isRegistered("double_it"));
    }

    @Test
    void zeroArity_allowed() {
        UdfRegistry.register("constant_pi", 0, args -> 3.0);
        assertEquals(3.0, UdfRegistry.call("constant_pi", new double[0]));
    }
}
