-- Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
-- and the EPL 1.0 (https://h2database.com/html/license.html).
-- Initial Developer: H2 Group
--

SET MODE Oracle;
> ok

CREATE TABLE DEPT(ID INT PRIMARY KEY, NAME VARCHAR(20));
> ok

CREATE TABLE EMP(ID INT, NAME VARCHAR(20), DEPT_ID INT);
> ok

CREATE TABLE PHONE(EMP_ID INT, NUM VARCHAR(20));
> ok

INSERT INTO DEPT VALUES (1, 'IT'), (2, 'HR');
> update count: 2

INSERT INTO EMP VALUES (10, 'Ann', 1), (11, 'Bob', NULL);
> update count: 2

INSERT INTO PHONE VALUES (10, '123');
> update count: 1

SELECT D.NAME, E.NAME FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+) ORDER BY D.ID;
> NAME NAME
> ---- ----
> IT   Ann
> HR   null
> rows (ordered): 2

-- the optional table may be listed and referenced first
SELECT * FROM EMP E, DEPT D WHERE D.ID(+) = E.DEPT_ID ORDER BY E.ID;
> ID NAME DEPT_ID ID   NAME
> -- ---- ------- ---- ----
> 10 Ann  1       1    IT
> 11 Bob  null    null null
> rows (ordered): 2

-- unqualified and schema-qualified columns
SELECT DEPT.NAME, ID FROM DEPT, PUBLIC.EMP WHERE DEPT.ID = DEPT_ID(+) AND PUBLIC.EMP.NAME(+) = 'x' ORDER BY DEPT.ID;
> exception AMBIGUOUS_COLUMN_NAME_1

SELECT D.NAME, E.NAME FROM DEPT D, PUBLIC.EMP WHERE D.ID = PUBLIC.EMP.DEPT_ID(+) ORDER BY D.ID;
> exception COLUMN_NOT_FOUND_1

SELECT D.NAME, E.NAME FROM DEPT D, EMP E WHERE D.ID = DEPT_ID(+) ORDER BY D.ID;
> NAME NAME
> ---- ----
> IT   Ann
> HR   null
> rows (ordered): 2

-- a filter with (+) is a part of the join condition
SELECT D.NAME, E.NAME FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+) AND E.NAME(+) = 'Zed' ORDER BY D.ID;
> NAME NAME
> ---- ----
> IT   null
> HR   null
> rows (ordered): 2

-- a filter without (+) is applied after the join
SELECT D.NAME FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+) AND E.ID IS NULL;
>> HR

-- without a join predicate the operator has no effect
SELECT NAME FROM EMP E WHERE E.ID(+) = 10;
>> Ann

-- chain of outer joins, listed in reverse order
SELECT D.NAME, E.NAME, P.NUM FROM PHONE P, EMP E, DEPT D
    WHERE P.EMP_ID(+) = E.ID AND E.DEPT_ID(+) = D.ID ORDER BY D.ID;
> NAME NAME NUM
> ---- ---- ----
> IT   Ann  123
> HR   null null
> rows (ordered): 2

-- one table outer joined to two tables, together with an inner join
SELECT D.NAME, X.NAME, E.NAME FROM DEPT D, DEPT X, EMP E
    WHERE X.ID = D.ID AND E.DEPT_ID(+) = D.ID AND E.DEPT_ID(+) = X.ID ORDER BY D.ID;
> NAME NAME NAME
> ---- ---- ----
> IT   IT   Ann
> HR   HR   null
> rows (ordered): 2

SELECT D.NAME, (SELECT COUNT(*) FROM EMP E, PHONE P WHERE E.ID = P.EMP_ID(+) AND E.DEPT_ID = D.ID) C
    FROM DEPT D ORDER BY D.ID;
> NAME C
> ---- -
> IT   1
> HR   0
> rows (ordered): 2

SELECT D.NAME, COUNT(E.ID) C FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+) AND E.ID(+) > ?
    GROUP BY D.NAME ORDER BY D.NAME;
{
0
> NAME C
> ---- -
> HR   0
> IT   1
> rows (ordered): 2
};
> update count: 0

SELECT (SELECT COUNT(*) FROM EMP E WHERE E.DEPT_ID(+) = D.ID) FROM DEPT D;
> exception FEATURE_NOT_SUPPORTED_1

CREATE VIEW V AS SELECT D.NAME DNAME, E.NAME ENAME FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+);
> ok

SELECT * FROM V ORDER BY DNAME;
> DNAME ENAME
> ----- -----
> HR    null
> IT    Ann
> rows (ordered): 2

DROP VIEW V;
> ok

SELECT * FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+) OR E.ID = 1;
> exception FEATURE_NOT_SUPPORTED_1

SELECT * FROM DEPT D, EMP E WHERE D.ID(+) = E.DEPT_ID(+);
> exception FEATURE_NOT_SUPPORTED_1

SELECT * FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+) AND E.ID = D.ID(+);
> exception FEATURE_NOT_SUPPORTED_1

SELECT * FROM DEPT D, EMP E LEFT JOIN PHONE P ON P.EMP_ID = E.ID WHERE D.ID = E.DEPT_ID(+);
> exception FEATURE_NOT_SUPPORTED_1

SELECT E.NAME(+) FROM EMP E;
> exception SCHEMA_NOT_FOUND_1

SET MODE Regular;
> ok

SELECT * FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+);
> exception SCHEMA_NOT_FOUND_1

DROP TABLE DEPT, EMP, PHONE;
> ok
