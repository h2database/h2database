/*
 * Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
 * and the EPL 1.0 (https://h2database.com/html/license.html).
 * Initial Developer: H2 Group
 */
package org.h2.command.ddl;

import org.h2.api.ErrorCode;
import org.h2.command.CommandInterface;
import org.h2.engine.Database;
import org.h2.engine.SessionLocal;
import org.h2.message.DbException;
import org.h2.schema.FunctionAlias;
import org.h2.schema.FunctionAlias.ProcedureParameter;
import org.h2.schema.Schema;
import org.h2.util.StringUtils;

/**
 * This class represents the statement
 * CREATE ALIAS
 */
public class CreateFunctionAlias extends SchemaCommand {

    private String aliasName;
    private String javaClassMethod;
    private boolean deterministic;
    private boolean ifNotExists;
    private boolean force;
    private String source;
    private ProcedureParameter[] procedureParameters;
    private int dynamicResultSets;

    public CreateFunctionAlias(SessionLocal session, Schema schema) {
        super(session, schema);
    }

    @Override
    public long update() {
        session.getUser().checkAdmin();
        Database db = getDatabase();
        Schema schema = getSchema();
        // Take the exclusive metadata lock before the existence check, like
        // CreateTable does, so that a concurrent CREATE ALIAS waits before
        // its own check instead of winning between this check and the
        // insert. Otherwise an alias created in between would cause the
        // internal error "object already exists" instead of the no-op that
        // IF NOT EXISTS promises.
        db.lockMeta(session);
        if (schema.findFunctionOrAggregate(aliasName) != null) {
            if (!ifNotExists) {
                throw DbException.get(ErrorCode.FUNCTION_ALIAS_ALREADY_EXISTS_1, aliasName);
            }
        } else {
            int id = getObjectId();
            FunctionAlias functionAlias;
            if (procedureParameters != null) {
                functionAlias = FunctionAlias.newProcedureInstance(schema, id, aliasName, javaClassMethod,
                        procedureParameters, dynamicResultSets, force);
            } else if (javaClassMethod != null) {
                functionAlias = FunctionAlias.newInstance(schema, id, aliasName, javaClassMethod, force);
            } else {
                functionAlias = FunctionAlias.newInstanceFromSource(schema, id, aliasName, source, force);
            }
            functionAlias.setDeterministic(deterministic);
            db.addSchemaObject(session, functionAlias);
        }
        return 0;
    }

    public void setAliasName(String name) {
        this.aliasName = name;
    }

    /**
     * Set the qualified method name after removing whitespace.
     *
     * @param method the qualified method name
     */
    public void setJavaClassMethod(String method) {
        this.javaClassMethod = StringUtils.replaceAll(method, " ", "");
    }

    public void setIfNotExists(boolean ifNotExists) {
        this.ifNotExists = ifNotExists;
    }

    public void setForce(boolean force) {
        this.force = force;
    }

    public void setDeterministic(boolean deterministic) {
        this.deterministic = deterministic;
    }

    public void setSource(String source) {
        this.source = source;
    }

    /**
     * Make this command create a stored procedure.
     *
     * @param parameters the procedure parameters
     * @param dynamicResultSets the maximum number of dynamic result sets
     */
    public void setProcedure(ProcedureParameter[] parameters, int dynamicResultSets) {
        this.procedureParameters = parameters;
        this.dynamicResultSets = dynamicResultSets;
    }

    @Override
    public int getType() {
        return CommandInterface.CREATE_ALIAS;
    }

}
