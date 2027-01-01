/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.expression;

import java.util.LinkedHashMap;

import org.h2.api.ErrorCode;
import org.h2.command.query.Select;
import org.h2.command.query.SelectGroups;
import org.h2.command.query.SelectListColumnResolver;
import org.h2.engine.Database;
import org.h2.engine.SessionLocal;
import org.h2.expression.analysis.DataAnalysisOperation;
import org.h2.expression.condition.Comparison;
import org.h2.index.IndexCondition;
import org.h2.message.DbException;
import org.h2.mode.ModeFunction;
import org.h2.schema.Constant;
import org.h2.schema.Schema;
import org.h2.table.Column;
import org.h2.table.ColumnResolver;
import org.h2.table.Table;
import org.h2.table.TableFilter;
import org.h2.util.ParserUtil;
import org.h2.util.StringUtils;
import org.h2.value.TypeInfo;
import org.h2.value.Value;
import org.h2.value.ValueBigint;
import org.h2.value.ValueBoolean;
import org.h2.value.ValueDecfloat;
import org.h2.value.ValueDouble;
import org.h2.value.ValueInteger;
import org.h2.value.ValueNumeric;
import org.h2.value.ValueReal;
import org.h2.value.ValueSmallint;
import org.h2.value.ValueTinyint;

/**
 * A column reference expression that represents a column of a table or view.
 */
public final class ExpressionColumn extends Expression {

    private final Database database;
    private final String schemaName;
    private final String tableAlias;
    private final String columnName;
    private final boolean rowId;
    private final boolean quotedName;
    private ColumnResolver columnResolver;
    private int queryLevel;
    private Column column;

    /**
     * Whether this column reference was resolved through the name of the
     * table behind a synonym instead of the exposed name of the table
     * reference.
     */
    private boolean mappedToSynonymTarget;

    /**
     * Creates a new column reference for metadata of queries; should not be
     * used as normal expression.
     *
     * @param database
     *            the database
     * @param column
     *            the column
     */
    public ExpressionColumn(Database database, Column column) {
        this.database = database;
        this.column = column;
        columnName = tableAlias = schemaName = null;
        rowId = column.isRowId();
        quotedName = true;
    }

    /**
     * Creates a new instance of column reference for regular columns as normal
     * expression.
     *
     * @param database
     *            the database
     * @param schemaName
     *            the schema name, or {@code null}
     * @param tableAlias
     *            the table alias name, table name, or {@code null}
     * @param columnName
     *            the column name
     */
    public ExpressionColumn(Database database, String schemaName, String tableAlias, String columnName) {
        this(database, schemaName, tableAlias, columnName, true);
    }

    /**
     * Creates a new instance of column reference for regular columns as normal
     * expression.
     *
     * @param database
     *            the database
     * @param schemaName
     *            the schema name, or {@code null}
     * @param tableAlias
     *            the table alias name, table name, or {@code null}
     * @param columnName
     *            the column name
     * @param quotedName
     *            whether name was quoted
     */
    public ExpressionColumn(Database database, String schemaName, String tableAlias, String columnName,
            boolean quotedName) {
        this.database = database;
        this.schemaName = schemaName;
        this.tableAlias = tableAlias;
        this.columnName = columnName;
        rowId = false;
        this.quotedName = quotedName;
    }

    /**
     * Creates a new instance of column reference for {@code _ROWID_} column as
     * normal expression.
     *
     * @param database
     *            the database
     * @param schemaName
     *            the schema name, or {@code null}
     * @param tableAlias
     *            the table alias name, table name, or {@code null}
     */
    public ExpressionColumn(Database database, String schemaName, String tableAlias) {
        this.database = database;
        this.schemaName = schemaName;
        this.tableAlias = tableAlias;
        columnName = Column.ROWID;
        quotedName = rowId = true;
    }

    @Override
    public StringBuilder getUnenclosedSQL(StringBuilder builder, int sqlFlags) {
        TableFilter filter;
        if (tableAlias != null && columnResolver instanceof TableFilter
                && (filter = (TableFilter) columnResolver).getSynonym() != null) {
            /*
             * The table reference is written as "table AS synonym" in the
             * regenerated SQL, so the qualifier must be the synonym name.
             */
            ParserUtil.quoteIdentifier(builder, filter.getTableAlias(), sqlFlags).append('.');
        } else if (tableAlias != null) {
            if (schemaName != null) {
                ParserUtil.quoteIdentifier(builder, schemaName, sqlFlags).append('.');
            }
            ParserUtil.quoteIdentifier(builder, tableAlias, sqlFlags).append('.');
        } else if (column != null && isCommonJoinColumn()) {
            /*
             * An unqualified reference to a common column of NATURAL JOIN or
             * JOIN ... USING. The regenerated SQL may not preserve the common
             * column information (the join specification can be rewritten into
             * a plain condition), so the reference must be qualified to stay
             * unambiguous when it is parsed again.
             */
            String alias = columnResolver.getTableAlias();
            if (alias != null) {
                ParserUtil.quoteIdentifier(builder, alias, sqlFlags).append('.');
            }
        }
        if (column != null) {
            if (columnResolver != null && columnResolver.hasDerivedColumnList()) {
                ParserUtil.quoteIdentifier(builder, columnResolver.getColumnName(column), sqlFlags);
            } else {
                column.getSQL(builder, sqlFlags);
            }
        } else if (rowId) {
            builder.append(columnName);
        } else if (!quotedName && ModeFunction.getCompatibilityDateTimeValueFunction(database,
                StringUtils.toUpperEnglish(columnName), -1) != null) {
            /*
             * An unresolved bare reference to a compatibility datetime
             * function such as SYSDATE must be written unquoted, otherwise
             * it is read back as a quoted column name and cannot be
             * resolved to the function any more.
             */
            builder.append(columnName);
        } else {
            ParserUtil.quoteIdentifier(builder, columnName, sqlFlags);
        }
        return builder;
    }

    public TableFilter getTableFilter() {
        return columnResolver == null ? null : columnResolver.getTableFilter();
    }

    /**
     * Whether this column is bound to a column of a table or of a select list.
     *
     * @return whether the column is mapped
     */
    public boolean isMapped() {
        return columnResolver != null;
    }

    /**
     * Check whether this expression was resolved as a common column of a
     * NATURAL JOIN or JOIN ... USING.
     *
     * @return whether this is a common join column
     */
    private boolean isCommonJoinColumn() {
        if (columnResolver != null) {
            TableFilter tableFilter = columnResolver.getTableFilter();
            if (tableFilter != null) {
                if (tableFilter.isCommonJoinColumnToExclude(column)) {
                    return true;
                }
                LinkedHashMap<Column, Column> commonJoinColumns = tableFilter.getCommonJoinColumns();
                return commonJoinColumns != null && commonJoinColumns.containsKey(column);
            }
        }
        return false;
    }

    @Override
    public void mapColumns(ColumnResolver resolver, int level, int state) {
        boolean toSynonymTarget = false;
        if (tableAlias != null && !database.equalsIdentifiers(tableAlias, resolver.getTableAlias())
                || schemaName != null && !database.equalsIdentifiers(schemaName, resolver.getSchemaName())) {
            if (tableAlias == null || !(resolver instanceof TableFilter)
                    || !((TableFilter) resolver).isSynonymTarget(database, schemaName, tableAlias)) {
                return;
            }
            toSynonymTarget = true;
        }
        if (rowId) {
            Column col = resolver.getRowIdColumn();
            if (col != null) {
                mapColumn(resolver, col, level, toSynonymTarget);
            }
            return;
        }
        Column col = resolver.findColumn(columnName);
        if (col != null) {
            if (tableAlias == null) {
                TableFilter tableFilter = resolver.getTableFilter();
                if (tableFilter != null) {
                    if (tableFilter.isCommonJoinColumnToExclude(col)) {
                        /*
                         * A right-side operand column of NATURAL JOIN or JOIN
                         * ... USING. An unqualified name references the common
                         * column, which is resolved via the left-side filter,
                         * so this column must not participate in resolution to
                         * avoid a false ambiguity.
                         */
                        return;
                    }
                    LinkedHashMap<Column, Column> commonJoinColumns = tableFilter.getCommonJoinColumns();
                    if (commonJoinColumns != null) {
                        Column replacement = commonJoinColumns.get(col);
                        if (replacement != null && replacement != col) {
                            /*
                             * A common column of a converted RIGHT JOIN. The
                             * value of the common column comes from the
                             * replacement (right-side) filter.
                             */
                            mapColumn(tableFilter.getCommonJoinColumnsFilter(col), replacement, level,
                                    toSynonymTarget);
                            return;
                        }
                    }
                }
            }
            mapColumn(resolver, col, level, toSynonymTarget);
            return;
        }
        Column[] columns = resolver.getSystemColumns();
        for (int i = 0; columns != null && i < columns.length; i++) {
            col = columns[i];
            if (database.equalsIdentifiers(columnName, col.getName())) {
                mapColumn(resolver, col, level, toSynonymTarget);
                return;
            }
        }
    }

    private void mapColumn(ColumnResolver resolver, Column col, int level, boolean toSynonymTarget) {
        if (this.columnResolver == null) {
            queryLevel = level;
            column = col;
            this.columnResolver = resolver;
            mappedToSynonymTarget = toSynonymTarget;
        } else if (queryLevel == level && this.columnResolver != resolver) {
            if (resolver instanceof SelectListColumnResolver) {
                // ignore - already mapped, that's ok
            } else if (toSynonymTarget != mappedToSynonymTarget) {
                // a reference through the exposed name takes precedence
                if (mappedToSynonymTarget) {
                    column = col;
                    this.columnResolver = resolver;
                    mappedToSynonymTarget = false;
                }
            } else {
                throw DbException.get(ErrorCode.AMBIGUOUS_COLUMN_NAME_1, columnName);
            }
        }
    }

    @Override
    public Expression optimize(SessionLocal session) {
        if (columnResolver == null) {
            Schema schema = session.getDatabase().findSchema(
                    tableAlias == null ? session.getCurrentSchemaName() : tableAlias);
            if (schema != null) {
                Constant constant = schema.findConstant(columnName);
                if (constant != null) {
                    return constant.getValue();
                }
            }
            return optimizeOther();
        }
        return columnResolver.optimize(this, column);
    }

    /**
     * Check whether this name, if it is not a column of any table, is a
     * constant.
     *
     * @param session the session
     * @return whether it is a constant
     */
    public boolean isConstant(SessionLocal session) {
        Schema schema = session.getDatabase().findSchema(
                tableAlias == null ? session.getCurrentSchemaName() : tableAlias);
        return schema != null && schema.findConstant(columnName) != null;
    }

    /**
     * Check whether this name, if it is not a column of any table, is a
     * compatibility datetime function such as SYSDATE.
     *
     * @return whether it is a compatibility datetime function
     */
    public boolean isCompatibilityFunction() {
        return tableAlias == null && !quotedName && ModeFunction.getCompatibilityDateTimeValueFunction(database,
                StringUtils.toUpperEnglish(columnName), -1) != null;
    }

    private Expression optimizeOther() {
        if (tableAlias == null && !quotedName) {
            Expression e = ModeFunction.getCompatibilityDateTimeValueFunction(database,
                    StringUtils.toUpperEnglish(columnName), -1);
            if (e != null) {
                return e;
            }
        }
        throw getColumnException(ErrorCode.COLUMN_NOT_FOUND_1);
    }

    /**
     * Get exception to throw, with column and table info added
     *
     * @param code SQL error code
     * @return DbException
     */
    public DbException getColumnException(int code) {
        String name = columnName;
        if (tableAlias != null) {
            if (schemaName != null) {
                name = schemaName + '.' + tableAlias + '.' + name;
            } else {
                name = tableAlias + '.' + name;
            }
        }
        return DbException.get(code, name);
    }

    @Override
    public void updateAggregate(SessionLocal session, int stage) {
        Select select = columnResolver.getSelect();
        if (select == null) {
            throw DbException.get(ErrorCode.MUST_GROUP_BY_COLUMN_1, getTraceSQL());
        }
        if (stage == DataAnalysisOperation.STAGE_RESET) {
            return;
        }
        SelectGroups groupData = select.getGroupDataIfCurrent(false);
        if (groupData == null) {
            // this is a different level (the enclosing query)
            return;
        }
        Value v = (Value) groupData.getCurrentGroupExprData(this);
        if (v == null) {
            groupData.setCurrentGroupExprData(this, columnResolver.getValue(column));
        } else if (!select.isGroupWindowStage2()) {
            if (!session.areEqual(columnResolver.getValue(column), v)) {
                throw DbException.get(ErrorCode.MUST_GROUP_BY_COLUMN_1, getTraceSQL());
            }
        }
    }

    @Override
    public Value getValue(SessionLocal session) {
        Select select = columnResolver.getSelect();
        if (select != null) {
            SelectGroups groupData = select.getGroupDataIfCurrent(false);
            if (groupData != null) {
                Value v = (Value) groupData.getCurrentGroupExprData(this);
                if (v != null) {
                    return v;
                }
                if (select.isGroupWindowStage2()) {
                    throw DbException.get(ErrorCode.MUST_GROUP_BY_COLUMN_1, getTraceSQL());
                }
            }
        }
        Value value = columnResolver.getValue(column);
        if (value == null) {
            if (select == null) {
                throw DbException.get(ErrorCode.NULL_NOT_ALLOWED, getTraceSQL());
            } else {
                throw DbException.get(ErrorCode.MUST_GROUP_BY_COLUMN_1, getTraceSQL());
            }
        }
        return value;
    }

    @Override
    public TypeInfo getType() {
        return column != null ? column.getType() : rowId ? TypeInfo.TYPE_BIGINT : TypeInfo.TYPE_UNKNOWN;
    }

    @Override
    public void setEvaluatable(TableFilter tableFilter, boolean b) {
    }

    public Column getColumn() {
        return column;
    }

    /**
     * Returns the schema name as written in the query.
     *
     * @return the schema name, or {@code null}
     */
    public String getOriginalSchemaName() {
        return schemaName;
    }

    public String getOriginalColumnName() {
        return columnName;
    }

    public String getOriginalTableAliasName() {
        return tableAlias;
    }

    @Override
    public String getColumnName(SessionLocal session, int columnIndex) {
        if (column != null) {
            if (columnResolver != null) {
                return columnResolver.getColumnName(column);
            }
            return column.getName();
        }
        return columnName;
    }

    @Override
    public String getSchemaName() {
        Table table = column.getTable();
        return table == null ? null : table.getSchema().getName();
    }

    @Override
    public String getTableName() {
        Table table = column.getTable();
        return table == null ? null : table.getName();
    }

    @Override
    public String getAlias(SessionLocal session, int columnIndex) {
        if (column != null) {
            if (columnResolver != null) {
                return columnResolver.getColumnName(column);
            }
            return column.getName();
        }
        if (tableAlias != null) {
            return tableAlias + '.' + columnName;
        }
        return columnName;
    }

    @Override
    public String getColumnNameForView(SessionLocal session, int columnIndex, boolean cte) {
        return getAlias(session, columnIndex);
    }

    @Override
    public boolean isIdentity() {
        return column.isIdentity();
    }

    @Override
    public int getNullable() {
        return column.isNullable() ? Column.NULLABLE : Column.NOT_NULLABLE;
    }

    @Override
    public boolean isEverything(ExpressionVisitor visitor) {
        switch (visitor.getType()) {
        case ExpressionVisitor.OPTIMIZABLE_AGGREGATE:
            return false;
        case ExpressionVisitor.INDEPENDENT:
            return this.queryLevel < visitor.getQueryLevel();
        case ExpressionVisitor.EVALUATABLE:
            // if this column belongs to a 'higher level' query and is
            // therefore just a parameter
            if (visitor.getQueryLevel() < this.queryLevel) {
                return true;
            }
            if (getTableFilter() == null) {
                return false;
            }
            return getTableFilter().isEvaluatable();
        case ExpressionVisitor.SET_MAX_DATA_MODIFICATION_ID:
            if (column != null) {
                visitor.addDataModificationId(column.getTable().getMaxDataModificationId());
            }
            return true;
        case ExpressionVisitor.NOT_FROM_RESOLVER:
            return columnResolver != visitor.getResolver();
        case ExpressionVisitor.GET_DEPENDENCIES:
            if (column != null) {
                visitor.addDependency(column.getTable());
            }
            return true;
        case ExpressionVisitor.GET_COLUMNS1:
            if (column == null) {
                throw DbException.get(ErrorCode.COLUMN_NOT_FOUND_1, getTraceSQL());
            }
            visitor.addColumn1(column);
            return true;
        case ExpressionVisitor.GET_COLUMNS2:
            if (column == null) {
                throw DbException.get(ErrorCode.COLUMN_NOT_FOUND_1, getTraceSQL());
            }
            visitor.addColumn2(column);
            return true;
        case ExpressionVisitor.DECREMENT_QUERY_LEVEL: {
            if (column == null) {
                throw DbException.get(ErrorCode.COLUMN_NOT_FOUND_1, getTraceSQL());
            }
            if (visitor.getColumnResolvers().contains(columnResolver)) {
                int decrement = visitor.getQueryLevel();
                if (decrement > 0) {
                    if (queryLevel > 0) {
                        queryLevel--;
                        return true;
                    }
                    throw DbException.getInternalError("queryLevel=0");
                }
                return queryLevel > 0;
            }
        }
        //$FALL-THROUGH$
        default:
            return true;
        }
    }

    @Override
    public int getCost() {
        return 2;
    }

    @Override
    public void createIndexConditions(SessionLocal session, TableFilter filter) {
        TableFilter tf = getTableFilter();
        if (filter == tf && column.getType().getValueType() == Value.BOOLEAN) {
            filter.addIndexCondition(IndexCondition.get(Comparison.EQUAL, this, ValueExpression.TRUE));
        }
    }

    @Override
    public Expression getNotIfPossible(SessionLocal session) {
        Expression o = optimize(session);
        if (o != this) {
            return o.getNotIfPossible(session);
        }
        Value v;
        switch (column.getType().getValueType()) {
        case Value.BOOLEAN:
            v = ValueBoolean.FALSE;
            break;
        case Value.TINYINT:
            v = ValueTinyint.get((byte) 0);
            break;
        case Value.SMALLINT:
            v = ValueSmallint.get((short) 0);
            break;
        case Value.INTEGER:
            v = ValueInteger.get(0);
            break;
        case Value.BIGINT:
            v = ValueBigint.get(0L);
            break;
        case Value.NUMERIC:
            v = ValueNumeric.ZERO;
            break;
        case Value.REAL:
            v = ValueReal.ZERO;
            break;
        case Value.DOUBLE:
            v = ValueDouble.ZERO;
            break;
        case Value.DECFLOAT:
            v = ValueDecfloat.ZERO;
            break;
        default:
            /*
             * Can be replaced with CAST(column AS BOOLEAN) = FALSE, but this
             * replacement can't be optimized further, so it's better to leave
             * NOT (column) as is.
             */
            return null;
        }
        return new Comparison(Comparison.EQUAL, this, ValueExpression.get(v), false);
    }

}
