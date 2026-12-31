/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.schema;

import java.lang.reflect.Array;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Modifier;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.ResultSetMetaData;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Arrays;

import org.h2.Driver;
import org.h2.api.ErrorCode;
import org.h2.engine.Constants;
import org.h2.engine.DbObject;
import org.h2.engine.SessionLocal;
import org.h2.expression.Alias;
import org.h2.expression.Expression;
import org.h2.expression.ExpressionColumn;
import org.h2.jdbc.JdbcConnection;
import org.h2.jdbc.JdbcResultSetMetaData;
import org.h2.message.DbException;
import org.h2.message.Trace;
import org.h2.result.LocalResult;
import org.h2.result.ResultInterface;
import org.h2.table.Column;
import org.h2.util.JdbcUtils;
import org.h2.util.ParserUtil;
import org.h2.util.SourceCompiler;
import org.h2.util.StringUtils;
import org.h2.util.Utils;
import org.h2.value.DataType;
import org.h2.value.TypeInfo;
import org.h2.value.Value;
import org.h2.value.ValueNull;
import org.h2.value.ValueToObjectConverter;
import org.h2.value.ValueToObjectConverter2;

/**
 * Represents a user-defined function, or alias.
 * It is also used for stored procedures.
 *
 * @author Thomas Mueller
 * @author Gary Tong
 */
public final class FunctionAlias extends UserDefinedFunction {

    private String methodName;
    private String source;
    private JavaMethod[] javaMethods;
    private boolean deterministic;

    /**
     * Parameters of a stored procedure, or {@code null} for functions.
     */
    private ProcedureParameter[] procedureParameters;

    /**
     * The maximum number of dynamic result sets returned by a stored
     * procedure.
     */
    private int dynamicResultSets;

    private FunctionAlias(Schema schema, int id, String name) {
        super(schema, id, name, Trace.FUNCTION);
    }

    /**
     * Create a new alias based on a method name.
     *
     * @param schema the schema
     * @param id the id
     * @param name the name
     * @param javaClassMethod the class and method name
     * @param force create the object even if the class or method does not exist
     * @return the database object
     */
    public static FunctionAlias newInstance(
            Schema schema, int id, String name, String javaClassMethod,
            boolean force) {
        FunctionAlias alias = new FunctionAlias(schema, id, name);
        int paren = javaClassMethod.indexOf('(');
        int lastDot = javaClassMethod.lastIndexOf('.', paren < 0 ?
                javaClassMethod.length() : paren);
        if (lastDot < 0) {
            throw DbException.get(ErrorCode.SYNTAX_ERROR_1, javaClassMethod);
        }
        alias.className = javaClassMethod.substring(0, lastDot);
        alias.methodName = javaClassMethod.substring(lastDot + 1);
        alias.init(force);
        return alias;
    }

    /**
     * Create a new stored procedure based on a method name.
     *
     * @param schema the schema
     * @param id the id
     * @param name the name
     * @param javaClassMethod the class and method name
     * @param parameters the procedure parameters
     * @param dynamicResultSets the maximum number of dynamic result sets
     * @param force create the object even if the class or method does not exist
     * @return the database object
     */
    public static FunctionAlias newProcedureInstance(Schema schema, int id, String name, String javaClassMethod,
            ProcedureParameter[] parameters, int dynamicResultSets, boolean force) {
        if (dynamicResultSets > 1) {
            throw DbException.getUnsupportedException("DYNAMIC RESULT SETS " + dynamicResultSets);
        }
        if (dynamicResultSets > 0) {
            for (ProcedureParameter parameter : parameters) {
                if (parameter.getMode() != ParameterMode.IN) {
                    throw DbException.getUnsupportedException("OUT parameters with DYNAMIC RESULT SETS");
                }
            }
        }
        int paren = javaClassMethod.indexOf('(');
        int lastDot = javaClassMethod.lastIndexOf('.', paren < 0 ?
                javaClassMethod.length() : paren);
        if (lastDot < 0) {
            throw DbException.get(ErrorCode.SYNTAX_ERROR_1, javaClassMethod);
        }
        FunctionAlias alias = new FunctionAlias(schema, id, name);
        alias.procedureParameters = parameters;
        alias.dynamicResultSets = dynamicResultSets;
        alias.className = javaClassMethod.substring(0, lastDot);
        alias.methodName = javaClassMethod.substring(lastDot + 1);
        alias.init(force);
        return alias;
    }

    /**
     * Create a new alias based on source code.
     *
     * @param schema the schema
     * @param id the id
     * @param name the name
     * @param source the source code
     * @param force create the object even if the class or method does not exist
     * @return the database object
     */
    public static FunctionAlias newInstanceFromSource(
            Schema schema, int id, String name, String source, boolean force) {
        FunctionAlias alias = new FunctionAlias(schema, id, name);
        alias.source = source;
        alias.init(force);
        return alias;
    }

    private void init(boolean force) {
        try {
            // at least try to compile the class, otherwise the data type is not
            // initialized if it could be
            load();
        } catch (DbException e) {
            if (!force) {
                throw e;
            }
        }
    }

    private synchronized void load() {
        if (javaMethods != null) {
            return;
        }
        if (source != null) {
            loadFromSource();
        } else {
            loadClass();
        }
    }

    private void loadFromSource() {
        SourceCompiler compiler = database.getCompiler();
        synchronized (compiler) {
            String fullClassName = Constants.USER_PACKAGE + "." + getName();
            compiler.setSource(fullClassName, source);
            try {
                Method m = compiler.getMethod(fullClassName);
                JavaMethod method = new JavaMethod(m, 0);
                javaMethods = new JavaMethod[] {
                        method
                };
            } catch (DbException e) {
                throw e;
            } catch (Exception e) {
                throw DbException.get(ErrorCode.SYNTAX_ERROR_1, e, source);
            }
        }
    }

    private void loadClass() {
        Class<?> javaClass = JdbcUtils.loadUserClass(className);
        Method[] methods = javaClass.getMethods();
        ArrayList<JavaMethod> list = new ArrayList<>(1);
        for (int i = 0, len = methods.length; i < len; i++) {
            Method m = methods[i];
            if (!Modifier.isStatic(m.getModifiers())) {
                continue;
            }
            if (m.getName().equals(methodName) ||
                    getMethodSignature(m).equals(methodName)) {
                JavaMethod javaMethod = new JavaMethod(m, i);
                if (procedureParameters != null && !javaMethod.isProcedureMethod(procedureParameters,
                        dynamicResultSets)) {
                    continue;
                }
                for (JavaMethod old : list) {
                    if (old.getParameterCount() == javaMethod.getParameterCount()) {
                        throw DbException.get(ErrorCode.
                                METHODS_MUST_HAVE_DIFFERENT_PARAMETER_COUNTS_2,
                                old.toString(), javaMethod.toString());
                    }
                }
                list.add(javaMethod);
            }
        }
        if (list.isEmpty()) {
            throw DbException.get(
                    ErrorCode.PUBLIC_STATIC_JAVA_METHOD_NOT_FOUND_1,
                    methodName + " (" + className + ")");
        }
        javaMethods = list.toArray(new JavaMethod[0]);
        // Sort elements. Methods with a variable number of arguments must be at
        // the end. Reason: there could be one method without parameters and one
        // with a variable number. The one without parameters needs to be used
        // if no parameters are given.
        Arrays.sort(javaMethods);
    }

    private static String getMethodSignature(Method m) {
        StringBuilder buff = new StringBuilder(m.getName());
        buff.append('(');
        Class<?>[] parameterTypes = m.getParameterTypes();
        for (int i = 0, length = parameterTypes.length; i < length; i++) {
            if (i > 0) {
                // do not use a space here, because spaces are removed
                // in CreateFunctionAlias.setJavaClassMethod()
                buff.append(',');
            }
            Class<?> p = parameterTypes[i];
            if (p.isArray()) {
                buff.append(p.getComponentType().getName()).append("[]");
            } else {
                buff.append(p.getName());
            }
        }
        return buff.append(')').toString();
    }

    @Override
    public String getDropSQL() {
        if (procedureParameters != null) {
            return getSQL(new StringBuilder("DROP PROCEDURE IF EXISTS "), DEFAULT_SQL_FLAGS).toString();
        }
        return getSQL(new StringBuilder("DROP ALIAS IF EXISTS "), DEFAULT_SQL_FLAGS).toString();
    }

    @Override
    public String getCreateSQL() {
        if (procedureParameters != null) {
            return getCreateProcedureSQL();
        }
        StringBuilder builder = new StringBuilder("CREATE FORCE ALIAS ");
        getSQL(builder, DEFAULT_SQL_FLAGS);
        if (deterministic) {
            builder.append(" DETERMINISTIC");
        }
        if (source != null) {
            StringUtils.quoteStringSQL(builder.append(" AS "), source);
        } else {
            StringUtils.quoteStringSQL(builder.append(" FOR "), className + '.' + methodName);
        }
        return builder.toString();
    }

    private String getCreateProcedureSQL() {
        StringBuilder builder = new StringBuilder("CREATE FORCE PROCEDURE ");
        getSQL(builder, DEFAULT_SQL_FLAGS).append('(');
        for (int i = 0; i < procedureParameters.length; i++) {
            if (i > 0) {
                builder.append(", ");
            }
            ProcedureParameter parameter = procedureParameters[i];
            builder.append(parameter.getMode()).append(' ');
            ParserUtil.quoteIdentifier(builder, parameter.getName(), DEFAULT_SQL_FLAGS).append(' ');
            parameter.getType().getSQL(builder, DEFAULT_SQL_FLAGS);
        }
        builder.append(')');
        if (dynamicResultSets > 0) {
            builder.append(" DYNAMIC RESULT SETS ").append(dynamicResultSets);
        }
        builder.append(" LANGUAGE JAVA PARAMETER STYLE JAVA");
        StringUtils.quoteStringSQL(builder.append(" EXTERNAL NAME "), className + '.' + methodName);
        return builder.toString();
    }

    @Override
    public int getType() {
        return DbObject.FUNCTION_ALIAS;
    }

    @Override
    public synchronized void removeChildrenAndResources(SessionLocal session) {
        database.removeMeta(session, getId());
        className = null;
        methodName = null;
        javaMethods = null;
        invalidate();
    }

    /**
     * Find the Java method that matches the arguments.
     *
     * @param args the argument list
     * @return the Java method
     * @throws DbException if no matching method could be found
     */
    public JavaMethod findJavaMethod(Expression[] args) {
        load();
        int parameterCount = args.length;
        for (JavaMethod m : javaMethods) {
            int count = m.getParameterCount();
            if (count == parameterCount || (m.isVarArgs() &&
                    count <= parameterCount + 1)) {
                return m;
            }
        }
        throw DbException.get(ErrorCode.METHOD_NOT_FOUND_1, getName() + " (" +
                className + ", parameter count: " + parameterCount + ")");
    }

    public String getJavaMethodName() {
        return this.methodName;
    }

    /**
     * Get the Java methods mapped by this function.
     *
     * @return the Java methods.
     */
    public JavaMethod[] getJavaMethods() {
        load();
        return javaMethods;
    }

    public void setDeterministic(boolean deterministic) {
        this.deterministic = deterministic;
    }

    public boolean isDeterministic() {
        return deterministic;
    }

    public String getSource() {
        return source;
    }

    /**
     * Returns whether this object is a stored procedure.
     *
     * @return {@code true} for stored procedures, {@code false} for functions
     */
    public boolean isProcedure() {
        return procedureParameters != null;
    }

    /**
     * Returns the parameters of a stored procedure.
     *
     * @return the parameters, or {@code null} if this is not a stored
     *         procedure
     */
    public ProcedureParameter[] getProcedureParameters() {
        return procedureParameters;
    }

    public int getDynamicResultSets() {
        return dynamicResultSets;
    }

    /**
     * Call the stored procedure.
     *
     * @param session the session
     * @param args the values of the parameters; values of OUT parameters are
     *            ignored
     * @param outValues the array to receive values of OUT and INOUT parameters
     * @return the dynamic result set, or {@code null} if the procedure did not
     *         return one
     */
    public ResultInterface callProcedure(SessionLocal session, Value[] args, Value[] outValues) {
        load();
        return javaMethods[0].executeProcedure(session, procedureParameters, args, dynamicResultSets, outValues);
    }

    /**
     * Mode of a stored procedure parameter.
     */
    public enum ParameterMode {

        /**
         * Input parameter.
         */
        IN,

        /**
         * Output parameter.
         */
        OUT,

        /**
         * Input and output parameter.
         */
        INOUT

    }

    /**
     * A parameter of a stored procedure.
     */
    public static final class ProcedureParameter {

        private final String name;
        private final ParameterMode mode;
        private final TypeInfo type;

        public ProcedureParameter(String name, ParameterMode mode, TypeInfo type) {
            this.name = name;
            this.mode = mode;
            this.type = type;
        }

        public String getName() {
            return name;
        }

        public ParameterMode getMode() {
            return mode;
        }

        public TypeInfo getType() {
            return type;
        }

    }

    /**
     * There may be multiple Java methods that match a function name.
     * Each method must have a different number of parameters however.
     * This helper class represents one such method.
     */
    public static class JavaMethod implements Comparable<JavaMethod> {
        private final int id;
        private final Method method;
        private final TypeInfo dataType;
        private boolean hasConnectionParam;
        private boolean varArgs;
        private Class<?> varArgClass;
        private int paramCount;

        JavaMethod(Method method, int id) {
            this.method = method;
            this.id = id;
            Class<?>[] paramClasses = method.getParameterTypes();
            paramCount = paramClasses.length;
            if (paramCount > 0) {
                Class<?> paramClass = paramClasses[0];
                if (Connection.class.isAssignableFrom(paramClass)) {
                    hasConnectionParam = true;
                    paramCount--;
                }
            }
            if (paramCount > 0) {
                Class<?> lastArg = paramClasses[paramClasses.length - 1];
                if (lastArg.isArray() && method.isVarArgs()) {
                    varArgs = true;
                    varArgClass = lastArg.getComponentType();
                }
            }
            Class<?> returnClass = method.getReturnType();
            dataType = ResultSet.class.isAssignableFrom(returnClass) ? null
                    : ValueToObjectConverter2.classToType(returnClass);
        }

        @Override
        public String toString() {
            return method.toString();
        }

        /**
         * Check whether this method can implement a stored procedure with the
         * specified parameters. OUT and INOUT parameters must be arrays, and
         * dynamic result sets must be trailing {@code ResultSet[]} parameters.
         *
         * @param parameters the procedure parameters
         * @param dynamicResultSets the number of dynamic result sets
         * @return whether this method matches
         */
        boolean isProcedureMethod(ProcedureParameter[] parameters, int dynamicResultSets) {
            if (paramCount != parameters.length + dynamicResultSets) {
                return false;
            }
            Class<?>[] paramClasses = method.getParameterTypes();
            int p = hasConnectionParam ? 1 : 0;
            for (ProcedureParameter parameter : parameters) {
                if (parameter.getMode() != ParameterMode.IN && !paramClasses[p].isArray()) {
                    return false;
                }
                p++;
            }
            for (int i = 0; i < dynamicResultSets; i++) {
                if (paramClasses[p++] != ResultSet[].class) {
                    return false;
                }
            }
            return true;
        }

        /**
         * Call the stored procedure.
         *
         * @param session the session
         * @param parameters the procedure parameters
         * @param args the values of the parameters
         * @param dynamicResultSets the number of dynamic result sets
         * @param outValues the array to receive values of OUT and INOUT
         *            parameters
         * @return the dynamic result set, or {@code null}
         */
        ResultInterface executeProcedure(SessionLocal session, ProcedureParameter[] parameters, Value[] args,
                int dynamicResultSets, Value[] outValues) {
            Class<?>[] paramClasses = method.getParameterTypes();
            Object[] params = new Object[paramClasses.length];
            JdbcConnection conn = session.createConnection(false);
            int offset = 0;
            if (hasConnectionParam) {
                params[offset++] = conn;
            }
            int parameterCount = parameters.length;
            for (int i = 0; i < parameterCount; i++) {
                ProcedureParameter parameter = parameters[i];
                Class<?> paramClass = paramClasses[offset + i];
                Value v = args[i];
                if (parameter.getMode() == ParameterMode.IN) {
                    if (v == ValueNull.INSTANCE && paramClass.isPrimitive()) {
                        throw DbException.getInvalidValueException(parameter.getName(), null);
                    }
                    params[offset + i] = toJavaObject(v, paramClass, conn);
                } else {
                    Class<?> componentClass = paramClass.getComponentType();
                    Object holder = Array.newInstance(componentClass, 1);
                    if (parameter.getMode() == ParameterMode.INOUT && v != ValueNull.INSTANCE) {
                        Array.set(holder, 0, toJavaObject(v, componentClass, conn));
                    }
                    params[offset + i] = holder;
                }
            }
            for (int i = 0; i < dynamicResultSets; i++) {
                params[offset + parameterCount + i] = new ResultSet[1];
            }
            invokeProcedure(session, params);
            for (int i = 0; i < parameterCount; i++) {
                ProcedureParameter parameter = parameters[i];
                if (parameter.getMode() != ParameterMode.IN) {
                    TypeInfo type = parameter.getType();
                    Object o = Array.get(params[offset + i], 0);
                    outValues[i] = ValueToObjectConverter.objectToValue(session, o, type.getValueType())
                            .convertTo(type, session);
                }
            }
            for (int i = 0; i < dynamicResultSets; i++) {
                ResultSet rs = ((ResultSet[]) params[offset + parameterCount + i])[0];
                if (rs != null) {
                    return resultSetToResult(session, rs, Integer.MAX_VALUE);
                }
            }
            return null;
        }

        /**
         * Check if this function requires a database connection.
         *
         * @return if the function requires a connection
         */
        public boolean hasConnectionParam() {
            return this.hasConnectionParam;
        }

        /**
         * Call the user-defined function and return the value.
         *
         * @param session the session
         * @param args the argument list
         * @param columnList true if the function should only return the column
         *            list
         * @return the value
         */
        public Value getValue(SessionLocal session, Expression[] args, boolean columnList) {
            Object returnValue = execute(session, args, columnList);
            if (Value.class.isAssignableFrom(method.getReturnType())) {
                return (Value) returnValue;
            }
            return ValueToObjectConverter.objectToValue(session, returnValue, dataType.getValueType())
                    .convertTo(dataType, session);
        }

        /**
         * Call the table user-defined function and return the value.
         *
         * @param session the session
         * @param args the argument list
         * @param columnList true if the function should only return the column
         *            list
         * @return the value
         */
        public ResultInterface getTableValue(SessionLocal session, Expression[] args, boolean columnList) {
            Object o = execute(session, args, columnList);
            if (o == null) {
                throw DbException.get(ErrorCode.FUNCTION_MUST_RETURN_RESULT_SET_1, method.getName());
            }
            if (ResultInterface.class.isAssignableFrom(method.getReturnType())) {
                return (ResultInterface) o;
            }
            return resultSetToResult(session, (ResultSet) o, columnList ? 0 : Integer.MAX_VALUE);
        }

        /**
         * Create a result for the given result set.
         *
         * @param session the session
         * @param resultSet the result set
         * @param maxrows the maximum number of rows to read (0 to just read the
         *            meta data)
         * @return the value
         */
        public static ResultInterface resultSetToResult(SessionLocal session, ResultSet resultSet, int maxrows) {
            try (ResultSet rs = resultSet) {
                ResultSetMetaData meta = rs.getMetaData();
                int columnCount = meta.getColumnCount();
                Expression[] columns = new Expression[columnCount];
                for (int i = 0; i < columnCount; i++) {
                    String alias = meta.getColumnLabel(i + 1);
                    String name = meta.getColumnName(i + 1);
                    String columnTypeName = meta.getColumnTypeName(i + 1);
                    int columnType = DataType.convertSQLTypeToValueType(meta.getColumnType(i + 1), columnTypeName);
                    int precision = meta.getPrecision(i + 1);
                    int scale = meta.getScale(i + 1);
                    TypeInfo typeInfo;
                    if (meta instanceof JdbcResultSetMetaData) {
                        typeInfo = ((JdbcResultSetMetaData) meta).getColumnTypeInfo(i + 1);
                    } else if (columnType == Value.ARRAY && columnTypeName.endsWith(" ARRAY")) {
                        typeInfo = TypeInfo
                                .getTypeInfo(Value.ARRAY, -1L, 0,
                                        TypeInfo.getTypeInfo(DataType.getTypeByName(
                                                columnTypeName.substring(0, columnTypeName.length() - 6),
                                                session.getMode()).type));
                    } else {
                        typeInfo = TypeInfo.getTypeInfo(columnType, precision, scale, null);
                    }
                    Expression e = new ExpressionColumn(session.getDatabase(), new Column(name, typeInfo));
                    if (!alias.equals(name)) {
                        e = new Alias(e, alias, false);
                    }
                    columns[i] = e;
                }
                LocalResult result = new LocalResult(session, columns, columnCount, columnCount);
                for (int i = 0; i < maxrows && rs.next(); i++) {
                    Value[] list = new Value[columnCount];
                    for (int j = 0; j < columnCount; j++) {
                        TypeInfo type = columns[j].getType();
                        Value v = ValueToObjectConverter.objectToValue(session, rs.getObject(j + 1),
                                type.getValueType());
                        list[j] = meta instanceof JdbcResultSetMetaData ? v.convertTo(type, session) : v;
                    }
                    result.addRow(list);
                }
                result.done();
                return result;
            } catch (SQLException e) {
                throw DbException.convert(e);
            }
        }

        private Object execute(SessionLocal session, Expression[] args, boolean columnList) {
            Class<?>[] paramClasses = method.getParameterTypes();
            Object[] params = new Object[paramClasses.length];
            int p = 0;
            JdbcConnection conn = session.createConnection(columnList);
            if (hasConnectionParam && params.length > 0) {
                params[p++] = conn;
            }

            // allocate array for varArgs parameters
            Object varArg = null;
            if (varArgs) {
                int len = args.length - params.length + 1 +
                        (hasConnectionParam ? 1 : 0);
                varArg = Array.newInstance(varArgClass, len);
                params[params.length - 1] = varArg;
            }

            for (int a = 0, len = args.length; a < len; a++, p++) {
                boolean currentIsVarArg = varArgs &&
                        p >= paramClasses.length - 1;
                Class<?> paramClass;
                if (currentIsVarArg) {
                    paramClass = varArgClass;
                } else {
                    paramClass = paramClasses[p];
                }
                Value v = args[a].getValue(session);
                Object o;
                if (Value.class.isAssignableFrom(paramClass)) {
                    o = v;
                } else {
                    boolean primitive = paramClass.isPrimitive();
                    if (v == ValueNull.INSTANCE) {
                        if (primitive) {
                            if (columnList) {
                                // If the column list is requested, the parameters
                                // may be null. Need to set to default value,
                                // otherwise the function can't be called at all.
                                o = DataType.getDefaultForPrimitiveType(paramClass);
                            } else {
                                // NULL for a java primitive: return NULL
                                return null;
                            }
                        } else {
                            o = null;
                        }
                    } else {
                        o = ValueToObjectConverter.valueToObject(
                                (Class<?>) (primitive ? Utils.getNonPrimitiveClass(paramClass) : paramClass), v, conn);
                    }
                }
                if (currentIsVarArg) {
                    Array.set(varArg, p - params.length + 1, o);
                } else {
                    params[p] = o;
                }
            }
            boolean old = session.getAutoCommit();
            Value identity = session.getLastIdentity();
            boolean defaultConnection = session.getDatabase().
                    getSettings().defaultConnection;
            try {
                session.setAutoCommit(false);
                Object returnValue;
                try {
                    if (defaultConnection) {
                        Driver.setDefaultConnection(session.createConnection(columnList));
                    }
                    returnValue = method.invoke(null, params);
                    if (returnValue == null) {
                        return null;
                    }
                } catch (InvocationTargetException e) {
                    StringBuilder builder = new StringBuilder(method.getName()).append('(');
                    for (int i = 0, length = params.length; i < length; i++) {
                        if (i > 0) {
                            builder.append(", ");
                        }
                        builder.append(params[i]);
                    }
                    builder.append(')');
                    throw DbException.convertInvocation(e, builder.toString());
                } catch (Exception e) {
                    throw DbException.convert(e);
                }
                return returnValue;
            } finally {
                session.setLastIdentity(identity);
                session.setAutoCommit(old);
                if (defaultConnection) {
                    Driver.setDefaultConnection(null);
                }
            }
        }

        private static Object toJavaObject(Value v, Class<?> paramClass, JdbcConnection conn) {
            if (Value.class.isAssignableFrom(paramClass)) {
                return v;
            } else if (v == ValueNull.INSTANCE) {
                return null;
            }
            return ValueToObjectConverter.valueToObject(
                    (Class<?>) (paramClass.isPrimitive() ? Utils.getNonPrimitiveClass(paramClass) : paramClass), v,
                    conn);
        }

        private void invokeProcedure(SessionLocal session, Object[] params) {
            boolean old = session.getAutoCommit();
            Value identity = session.getLastIdentity();
            boolean defaultConnection = session.getDatabase().
                    getSettings().defaultConnection;
            try {
                session.setAutoCommit(false);
                try {
                    if (defaultConnection) {
                        Driver.setDefaultConnection(session.createConnection(false));
                    }
                    method.invoke(null, params);
                } catch (InvocationTargetException e) {
                    StringBuilder builder = new StringBuilder(method.getName()).append('(');
                    for (int i = 0, length = params.length; i < length; i++) {
                        if (i > 0) {
                            builder.append(", ");
                        }
                        builder.append(params[i]);
                    }
                    builder.append(')');
                    throw DbException.convertInvocation(e, builder.toString());
                } catch (Exception e) {
                    throw DbException.convert(e);
                }
            } finally {
                session.setLastIdentity(identity);
                session.setAutoCommit(old);
                if (defaultConnection) {
                    Driver.setDefaultConnection(null);
                }
            }
        }

        public Class<?>[] getColumnClasses() {
            return method.getParameterTypes();
        }

        /**
         * Returns data type information for regular functions or {@code null}
         * for table value functions.
         *
         * @return data type information for regular functions or {@code null}
         *         for table value functions
         */
        public TypeInfo getDataType() {
            return dataType;
        }

        public int getParameterCount() {
            return paramCount;
        }

        public boolean isVarArgs() {
            return varArgs;
        }

        @Override
        public int compareTo(JavaMethod m) {
            if (varArgs != m.varArgs) {
                return varArgs ? 1 : -1;
            }
            if (paramCount != m.paramCount) {
                return paramCount - m.paramCount;
            }
            if (hasConnectionParam != m.hasConnectionParam) {
                return hasConnectionParam ? 1 : -1;
            }
            return id - m.id;
        }

    }

}
