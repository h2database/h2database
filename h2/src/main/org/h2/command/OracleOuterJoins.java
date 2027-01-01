/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.command;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.LinkedHashSet;

import org.h2.api.ErrorCode;
import org.h2.command.query.Select;
import org.h2.engine.SessionLocal;
import org.h2.expression.ArrayConstructorByQuery;
import org.h2.expression.Expression;
import org.h2.expression.ExpressionColumn;
import org.h2.expression.Subquery;
import org.h2.expression.condition.ConditionAndOr;
import org.h2.expression.condition.ConditionAndOrN;
import org.h2.expression.condition.PredicateWithSubquery;
import org.h2.message.DbException;
import org.h2.table.TableFilter;

/**
 * Converts the Oracle outer join operator {@code (+)} of a WHERE clause into
 * outer joins between table filters.
 */
final class OracleOuterJoins {

    private final ArrayList<TableFilter> filters;

    private SessionLocal session;

    /** The columns marked with {@code (+)}. */
    private final IdentityHashMap<ExpressionColumn, Boolean> marked = new IdentityHashMap<>();

    /** The marked columns found in supported positions. */
    private final IdentityHashMap<ExpressionColumn, Boolean> found = new IdentityHashMap<>();

    /** The number of visits of marked columns, shared ones are counted again. */
    private int visits;

    /** The join predicates of each outer joined table. */
    private final HashMap<TableFilter, ArrayList<Expression>> joinConditions = new HashMap<>();

    /** The tables which have to precede an outer joined table. */
    private final HashMap<TableFilter, LinkedHashSet<TableFilter>> dependencies = new HashMap<>();

    /** Whether the current predicate references a column of an outer query. */
    private boolean correlated;

    /** Names of constants in the current predicate. */
    private final ArrayList<ExpressionColumn> constants = new ArrayList<>();

    /** Whether the current predicate contains a subquery. */
    private boolean subquery;

    private OracleOuterJoins(ArrayList<TableFilter> filters, ArrayList<ExpressionColumn> markedColumns) {
        this.filters = filters;
        for (ExpressionColumn c : markedColumns) {
            marked.put(c, Boolean.TRUE);
        }
    }

    /**
     * Apply the outer join operators of a WHERE clause.
     *
     * @param select the query
     * @param filters the table filters of the FROM clause
     * @param condition the WHERE condition
     * @param markedColumns the columns marked with {@code (+)}
     * @return the remaining WHERE condition, or {@code null}
     */
    static Expression apply(Select select, ArrayList<TableFilter> filters, Expression condition,
            ArrayList<ExpressionColumn> markedColumns) {
        return new OracleOuterJoins(filters, markedColumns).apply(select, condition);
    }

    private Expression apply(Select select, Expression condition) {
        session = select.getSession();
        for (TableFilter f : filters) {
            if (f.getJoin() != null || f.getNestedJoin() != null) {
                throw unsupported("(+) combined with ANSI joins");
            }
        }
        ArrayList<Expression> conjuncts = new ArrayList<>();
        split(condition, conjuncts);
        ArrayList<Expression> remaining = new ArrayList<>();
        // predicates with (+) which do not reference any other table
        LinkedHashMap<Expression, TableFilter> local = new LinkedHashMap<>();
        // tables referenced together by predicates without (+)
        ArrayList<LinkedHashSet<TableFilter>> unmarked = new ArrayList<>();
        for (Expression e : conjuncts) {
            LinkedHashSet<TableFilter> inner = new LinkedHashSet<>();
            LinkedHashSet<TableFilter> others = new LinkedHashSet<>();
            correlated = false;
            subquery = false;
            constants.clear();
            collect(e, inner, others);
            if (inner.isEmpty()) {
                if (others.size() > 1) {
                    unmarked.add(others);
                }
                remaining.add(e);
                continue;
            }
            if (subquery) {
                // ORA-01799, its references to other tables are unknown
                throw unsupported("(+) in a predicate with a subquery");
            }
            if (correlated) {
                throw unsupported("(+) in a predicate with a correlation column");
            }
            if (inner.size() > 1) {
                throw unsupported("A predicate may reference only one outer joined table");
            }
            // whether these are constants or outer columns is known only later
            constants.forEach(select::addConstantCandidate);
            TableFilter table = inner.iterator().next();
            if (others.contains(table)) {
                throw unsupported("(+) is missing on a column of the outer joined table");
            }
            if (others.isEmpty()) {
                local.put(e, table);
            } else {
                joinConditions.computeIfAbsent(table, k -> new ArrayList<>()).add(e);
                dependencies.computeIfAbsent(table, k -> new LinkedHashSet<>()).addAll(others);
            }
        }
        if (found.size() != marked.size()) {
            throw unsupported("(+) in this position");
        }
        useInnerJoins(unmarked, remaining);
        local.forEach((e, table) -> {
            if (joinConditions.containsKey(table)) {
                joinConditions.get(table).add(e);
            } else {
                // without a join predicate the operator has no effect
                remaining.add(e);
            }
        });
        join(select);
        return and(remaining);
    }

    /**
     * Like Oracle, use an inner join for a table if (+) is missing in some of
     * the predicates which join it with a table.
     */
    private void useInnerJoins(ArrayList<LinkedHashSet<TableFilter>> unmarked, ArrayList<Expression> remaining) {
        for (TableFilter table : filters) {
            LinkedHashSet<TableFilter> others = dependencies.get(table);
            if (others != null && unmarked.stream()
                    .anyMatch(u -> u.contains(table) && others.stream().anyMatch(u::contains))) {
                dependencies.remove(table);
                remaining.addAll(joinConditions.remove(table));
            }
        }
    }

    /**
     * Combine predicates into a flat conjunction, deeply nested ones could
     * cause a stack overflow.
     */
    private static Expression and(ArrayList<Expression> predicates) {
        if (predicates == null || predicates.isEmpty()) {
            return null;
        }
        return predicates.size() == 1 ? predicates.get(0) : new ConditionAndOrN(ConditionAndOr.AND, predicates);
    }

    private static void split(Expression e, ArrayList<Expression> conjuncts) {
        if (isAndOr(e, ConditionAndOr.AND)) {
            for (int i = 0, l = e.getSubexpressionCount(); i < l; i++) {
                split(e.getSubexpression(i), conjuncts);
            }
        } else {
            conjuncts.add(e);
        }
    }

    private static boolean isAndOr(Expression e, int type) {
        return e instanceof ConditionAndOr && ((ConditionAndOr) e).getAndOrType() == type
                || e instanceof ConditionAndOrN && ((ConditionAndOrN) e).getAndOrType() == type;
    }

    private void collect(Expression e, LinkedHashSet<TableFilter> inner, LinkedHashSet<TableFilter> others) {
        if (e instanceof ExpressionColumn) {
            ExpressionColumn column = (ExpressionColumn) e;
            TableFilter filter = find(column);
            if (marked.containsKey(column)) {
                if (filter == null) {
                    throw DbException.get(ErrorCode.COLUMN_NOT_FOUND_1, column.getOriginalColumnName());
                }
                found.put(column, Boolean.TRUE);
                visits++;
                inner.add(filter);
            } else if (filter != null) {
                others.add(filter);
            } else if (column.isConstant(session) || column.isCompatibilityFunction()) {
                // may still be bound to a column of an outer query
                constants.add(column);
            } else {
                correlated = true;
            }
            return;
        }
        if (e instanceof Subquery || e instanceof PredicateWithSubquery
                || e instanceof ArrayConstructorByQuery) {
            subquery = true;
        }
        int before = visits;
        for (int i = 0, l = e.getSubexpressionCount(); i < l; i++) {
            collect(e.getSubexpression(i), inner, others);
        }
        if (visits != before && isAndOr(e, ConditionAndOr.OR)) {
            throw unsupported("(+) in an operand of OR");
        }
    }

    /**
     * Find the table filter of a column with the usual resolution rules, or
     * return {@code null} for a column of an outer query or an unknown column.
     */
    private TableFilter find(ExpressionColumn column) {
        for (TableFilter f : filters) {
            column.mapColumns(f, 0, Expression.MAP_INITIAL);
        }
        return column.getTableFilter();
    }

    private void join(Select select) {
        // group the tables which are connected by outer joins
        HashMap<TableFilter, LinkedHashSet<TableFilter>> groups = new HashMap<>();
        dependencies.forEach((table, others) -> {
            LinkedHashSet<TableFilter> group = groups.computeIfAbsent(table, OracleOuterJoins::newGroup);
            for (TableFilter other : others) {
                LinkedHashSet<TableFilter> otherGroup = groups.computeIfAbsent(other, OracleOuterJoins::newGroup);
                if (otherGroup != group) {
                    group.addAll(otherGroup);
                    for (TableFilter f : otherGroup) {
                        groups.put(f, group);
                    }
                }
            }
        });
        ArrayList<TableFilter> pending = new ArrayList<>(filters);
        pending.removeIf(f -> !groups.containsKey(f));
        ArrayList<TableFilter> placed = new ArrayList<>();
        HashMap<LinkedHashSet<TableFilter>, TableFilter> roots = new HashMap<>();
        IdentityHashMap<TableFilter, TableFilter> rootOf = new IdentityHashMap<>();
        while (!pending.isEmpty()) {
            TableFilter next = null;
            // inner joined tables first, then outer joined ones in dependency order
            for (TableFilter f : pending) {
                if (!dependencies.containsKey(f)) {
                    next = f;
                    break;
                }
            }
            if (next == null) {
                for (TableFilter f : pending) {
                    if (placed.containsAll(dependencies.get(f))) {
                        next = f;
                        break;
                    }
                }
            }
            if (next == null) {
                throw unsupported("Two tables cannot be outer joined to each other");
            }
            pending.remove(next);
            placed.add(next);
            TableFilter root = null;
            for (TableFilter f : groups.get(next)) {
                root = rootOf.get(f);
                if (root != null) {
                    break;
                }
            }
            rootOf.put(next, root == null ? next : root);
            if (root != null) {
                select.removeTopFilter(next);
                root.addJoin(next, dependencies.containsKey(next), and(joinConditions.get(next)));
            }
        }
    }

    private static LinkedHashSet<TableFilter> newGroup(TableFilter filter) {
        LinkedHashSet<TableFilter> group = new LinkedHashSet<>();
        group.add(filter);
        return group;
    }

    private static DbException unsupported(String message) {
        return DbException.getUnsupportedException(message);
    }

}
