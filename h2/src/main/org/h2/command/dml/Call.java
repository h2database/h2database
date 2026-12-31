/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.command.dml;

import java.util.ArrayList;

import org.h2.api.ErrorCode;
import org.h2.command.CommandInterface;
import org.h2.command.Prepared;
import org.h2.engine.SessionLocal;
import org.h2.expression.Alias;
import org.h2.expression.Expression;
import org.h2.expression.ExpressionColumn;
import org.h2.expression.ExpressionVisitor;
import org.h2.expression.Parameter;
import org.h2.expression.function.table.TableFunction;
import org.h2.message.DbException;
import org.h2.result.LocalResult;
import org.h2.result.ResultInterface;
import org.h2.schema.FunctionAlias;
import org.h2.schema.FunctionAlias.ParameterMode;
import org.h2.schema.FunctionAlias.ProcedureParameter;
import org.h2.table.Column;
import org.h2.value.TypeInfo;
import org.h2.value.Value;
import org.h2.value.ValueNull;

/**
 * This class represents the statement
 * CALL.
 */
public class Call extends Prepared {

    private Expression expression;

    private TableFunction tableFunction;

    private Expression[] expressions;

    private FunctionAlias procedure;

    private Expression[] procedureArgs;

    /**
     * For each JDBC parameter (and result column) of a procedure call, the
     * index of the procedure argument it is passed to, or -1.
     */
    private int[] resultArgs;

    public Call(SessionLocal session) {
        super(session);
    }

    @Override
    public ResultInterface queryMeta() {
        int columnCount = expressions.length;
        LocalResult result = new LocalResult(session, expressions, columnCount, columnCount);
        result.done();
        return result;
    }

    @Override
    public long update() {
        if (procedure != null) {
            query(0).close();
            return 0;
        }
        if (tableFunction != null) {
            // this will throw an exception
            // methods returning a result set may not be called like this.
            return super.update();
        }
        Value v = expression.getValue(session);
        int type = v.getValueType();
        switch (type) {
        case Value.UNKNOWN:
        case Value.NULL:
            return 0;
        default:
            return v.getInt();
        }
    }

    @Override
    public ResultInterface query(long maxrows) {
        setCurrentRowNumber(1);
        if (procedure != null) {
            return callProcedure();
        }
        if (tableFunction != null) {
            return tableFunction.getValue(session);
        }
        LocalResult result = new LocalResult(session, expressions, 1, 1);
        result.addRow(expression.getValue(session));
        result.done();
        return result;
    }

    private ResultInterface callProcedure() {
        ProcedureParameter[] parameters = procedure.getProcedureParameters();
        int count = parameters.length;
        Value[] args = new Value[count];
        for (int i = 0; i < count; i++) {
            ProcedureParameter parameter = parameters[i];
            args[i] = parameter.getMode() == ParameterMode.OUT ? ValueNull.INSTANCE
                    : procedureArgs[i].getValue(session).convertTo(parameter.getType(), session);
        }
        Value[] outValues = new Value[count];
        ResultInterface dynamicResult = procedure.callProcedure(session, args, outValues);
        if (dynamicResult != null) {
            return dynamicResult;
        }
        int columnCount = expressions.length;
        LocalResult result = new LocalResult(session, expressions, columnCount, columnCount);
        if (procedure.getDynamicResultSets() == 0) {
            Value[] row = new Value[columnCount];
            for (int i = 0; i < columnCount; i++) {
                int argIndex = resultArgs[i];
                row[i] = argIndex < 0 ? ValueNull.INSTANCE
                        : parameters[argIndex].getMode() == ParameterMode.IN ? args[argIndex] : outValues[argIndex];
            }
            result.addRow(row);
        }
        result.done();
        return result;
    }

    private void prepareProcedure() {
        ProcedureParameter[] parameters = procedure.getProcedureParameters();
        int count = parameters.length;
        if (procedureArgs.length != count) {
            throw DbException.get(ErrorCode.INVALID_PARAMETER_COUNT_2, procedure.getName(), Integer.toString(count));
        }
        for (int i = 0; i < count; i++) {
            if (parameters[i].getMode() != ParameterMode.IN && !(procedureArgs[i] instanceof Parameter)) {
                throw DbException.getInvalidValueException(parameters[i].getName(), procedureArgs[i].getTraceSQL());
            }
        }
        // Values of OUT parameters are returned in a single row with one
        // column for each JDBC parameter, as expected by CallableStatement
        ArrayList<Parameter> jdbcParameters = getParameters();
        int columnCount = jdbcParameters != null ? jdbcParameters.size() : 0;
        expressions = new Expression[columnCount];
        resultArgs = new int[columnCount];
        for (int i = 0; i < columnCount; i++) {
            Parameter jdbcParameter = jdbcParameters.get(i);
            int argIndex = -1;
            for (int j = 0; j < count; j++) {
                if (procedureArgs[j] == jdbcParameter) {
                    argIndex = j;
                    break;
                }
            }
            resultArgs[i] = argIndex;
            Column column = argIndex >= 0 ? new Column(parameters[argIndex].getName(), parameters[argIndex].getType())
                    : new Column("P" + (i + 1), TypeInfo.TYPE_NULL);
            expressions[i] = new ExpressionColumn(getDatabase(), column);
        }
        for (int i = 0; i < count; i++) {
            procedureArgs[i] = procedureArgs[i].optimize(session);
        }
    }

    @Override
    public void prepare() {
        if (procedure != null) {
            prepareProcedure();
        } else if (tableFunction != null) {
            prepareAlways = true;
            tableFunction.optimize(session);
            ResultInterface result = tableFunction.getValueTemplate(session);
            int columnCount = result.getVisibleColumnCount();
            expressions = new Expression[columnCount];
            for (int i = 0; i < columnCount; i++) {
                String name = result.getColumnName(i);
                String alias = result.getAlias(i);
                Expression e = new ExpressionColumn(getDatabase(), new Column(name, result.getColumnType(i)));
                if (!alias.equals(name)) {
                    e = new Alias(e, alias, false);
                }
                expressions[i] = e;
            }
        } else {
            expressions = new Expression[] { expression = expression.optimize(session) };
        }
    }

    public void setExpression(Expression expression) {
        this.expression = expression;
    }

    public void setTableFunction(TableFunction tableFunction) {
        this.tableFunction = tableFunction;
    }

    /**
     * Set the stored procedure to call.
     *
     * @param procedure the stored procedure
     * @param args the arguments
     */
    public void setProcedure(FunctionAlias procedure, Expression[] args) {
        this.procedure = procedure;
        this.procedureArgs = args;
    }

    @Override
    public boolean isQuery() {
        return true;
    }

    @Override
    public boolean isTransactional() {
        return true;
    }

    @Override
    public boolean isReadOnly() {
        return procedure == null && tableFunction == null && expression.isEverything(ExpressionVisitor.READONLY_VISITOR);

    }

    @Override
    public int getType() {
        return CommandInterface.CALL;
    }

    @Override
    public boolean isCacheable() {
        return procedure == null && tableFunction == null;
    }

}
