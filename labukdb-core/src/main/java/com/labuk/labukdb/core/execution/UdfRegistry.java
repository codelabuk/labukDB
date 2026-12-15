package com.labuk.labukdb.core.execution;

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

/**
 * A process-wide registry of scalar user-defined functions usable inside a
 * computed {@code SELECT} expression (status-table #52) — e.g. {@code
 * SELECT my_func(a, b) AS x FROM t}. The embedding Java program registers a
 * function under a name before running a query, same static-singleton
 * convention {@code core.catalog.TableCatalog} already uses; {@code
 * SqlQueryTranslator} recognizes any {@code Function()} call whose name
 * matches a registered UDF as a {@link ComputedExpr.FunctionCall}, composed
 * freely with the rest of {@link ComputedExpr} (e.g. {@code my_func(a) + 1}),
 * nested UDF calls included.
 *
 * Deliberately narrow: every argument and the return value are plain {@code
 * double}s — the same "always promote to double" convention {@link
 * ComputedExpr}'s existing arithmetic already uses, so a UDF composes with
 * it with zero extra machinery; no string/boolean/object arguments, no
 * variadic arity. A UDF's own arity is declared at registration and
 * enforced at translation time (a call-site argument-count mismatch is a
 * clear translation-time error, not a runtime one). Scoped to a computed
 * {@code SELECT} expression only — a UDF call inside {@code WHERE} is not
 * supported yet (named scope boundary: {@code Predicate} has no function-
 * call concept at all, unlike {@code ComputedExpr}).
 */
public final class UdfRegistry {

    private UdfRegistry() {
    }

    /** The engine's own reserved aggregate/grouping function names — never registerable as a UDF, so dispatch order between them and a UDF is never ambiguous. */
    private static final Set<String> RESERVED_NAMES = Set.of("SUM", "COUNT", "MIN", "MAX", "AVG", "GROUPING", "GROUPING_ID");

    private record Entry(int arity, Function<double[], Double> impl) {
    }

    private static final Map<String, Entry> FUNCTIONS = new ConcurrentHashMap<>();

    /** Case-insensitive, matching every other function name in this engine's SQL surface. {@code impl} is called with exactly {@code arity} evaluated arguments, in SELECT-list order. */
    public static void register(String name, int arity, Function<double[], Double> impl) {
        if (arity < 0) {
            throw new IllegalArgumentException("A UDF's arity must be >= 0: " + name);
        }
        String upper = name.toUpperCase();
        if (RESERVED_NAMES.contains(upper)) {
            throw new IllegalArgumentException(
                    "'" + name + "' is a reserved aggregate/grouping function name and can't be registered as a UDF");
        }
        FUNCTIONS.put(upper, new Entry(arity, impl));
    }

    public static void unregister(String name) {
        FUNCTIONS.remove(name.toUpperCase());
    }

    public static boolean isRegistered(String name) {
        return FUNCTIONS.containsKey(name.toUpperCase());
    }

    public static int arityOf(String name) {
        Entry entry = FUNCTIONS.get(name.toUpperCase());
        if (entry == null) {
            throw new IllegalArgumentException("No UDF registered under the name '" + name + "'");
        }
        return entry.arity();
    }

    public static double call(String name, double[] args) {
        Entry entry = FUNCTIONS.get(name.toUpperCase());
        if (entry == null) {
            throw new IllegalArgumentException("No UDF registered under the name '" + name + "'");
        }
        return entry.impl().apply(args);
    }

    /** Test-only reset — avoids one test's registration leaking into another's under this static-singleton-registry convention. */
    public static void clear() {
        FUNCTIONS.clear();
    }
}
