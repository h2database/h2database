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
SELECT DEPT.NAME, PUBLIC.EMP.NAME FROM DEPT, PUBLIC.EMP WHERE DEPT.ID = PUBLIC.EMP.DEPT_ID(+) ORDER BY DEPT.ID;
> NAME NAME
> ---- ----
> IT   Ann
> HR   null
> rows (ordered): 2

CREATE SYNONYM STAFF FOR EMP;
> ok

-- a synonym referenced through the name of its target table
SELECT D.NAME, EMP.NAME FROM DEPT D, STAFF WHERE D.ID = EMP.DEPT_ID(+) ORDER BY D.ID;
> NAME NAME
> ---- ----
> IT   Ann
> HR   null
> rows (ordered): 2

DROP SYNONYM STAFF;
> ok

SELECT ID FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+);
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

-- inner, cross and natural joins are allowed
SELECT D.NAME, P.NUM FROM DEPT D INNER JOIN EMP E ON E.DEPT_ID = D.ID, PHONE P WHERE P.EMP_ID(+) = E.ID;
> NAME NUM
> ---- ---
> IT   123
> rows: 1

SELECT COUNT(*) FROM DEPT D CROSS JOIN EMP E, PHONE P WHERE P.EMP_ID(+) = E.ID;
>> 4

-- a table of an explicit join cannot be outer joined, its ON condition would apply to a null row
SELECT D.NAME FROM DEPT D INNER JOIN EMP E ON E.NAME = NVL(E.NAME, D.NAME) WHERE D.ID = E.DEPT_ID(+);
> exception FEATURE_NOT_SUPPORTED_1

SELECT D.NAME FROM DEPT D CROSS JOIN EMP E WHERE D.ID = E.DEPT_ID(+);
> exception FEATURE_NOT_SUPPORTED_1

CREATE TABLE LABEL(NAME VARCHAR(20), CODE INT);
> ok

INSERT INTO LABEL VALUES ('IT', 7);
> update count: 1

SELECT DEPT.NAME, E.NAME FROM DEPT NATURAL JOIN LABEL, EMP E WHERE E.DEPT_ID(+) = CODE - 6;
> NAME NAME
> ---- ----
> IT   Ann
> rows: 1

DROP TABLE LABEL;
> ok

SELECT * FROM DEPT WHERE DEPT (;
> exception FUNCTION_NOT_FOUND_1

SELECT * FROM DEPT WHERE DEPT (+;
> exception FUNCTION_NOT_FOUND_1

-- SYSDATE, SYSTIMESTAMP and constants are not correlation columns
SELECT D.NAME, E.NAME FROM DEPT D, EMP E
    WHERE D.ID = E.DEPT_ID(+) AND DATEADD(DAY, E.ID(+), DATE '2000-01-01') <= SYSDATE
    AND DATEADD(DAY, E.ID(+), TIMESTAMP '2000-01-01 00:00:00') <= SYSTIMESTAMP ORDER BY D.ID;
> NAME NAME
> ---- ----
> IT   Ann
> HR   null
> rows (ordered): 2

CREATE CONSTANT MAX_ID VALUE 100;
> ok

SELECT D.NAME, E.NAME FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+) AND E.ID(+) < MAX_ID ORDER BY D.ID;
> NAME NAME
> ---- ----
> IT   Ann
> HR   null
> rows (ordered): 2

DROP CONSTANT MAX_ID;
> ok

-- common columns of NATURAL JOIN and JOIN ... USING are not ambiguous
CREATE TABLE A(ID INT);
> ok

CREATE TABLE C(ID INT);
> ok

CREATE TABLE B(BID INT);
> ok

INSERT INTO A VALUES 1, 2;
> update count: 2

INSERT INTO C VALUES 1, 2;
> update count: 2

INSERT INTO B VALUES 1;
> update count: 1

SELECT ID, BID FROM A NATURAL JOIN C, B WHERE B.BID(+) = ID ORDER BY ID;
> ID BID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

SELECT ID, BID FROM A JOIN C USING (ID), B WHERE B.BID(+) = ID AND ID = 1;
> ID BID
> -- ---
> 1  1
> rows: 1

DROP TABLE A, B, C;
> ok

CREATE TABLE A(ID INT);
> ok

CREATE TABLE B(ID INT);
> ok

INSERT INTO A VALUES 1, 2;
> update count: 2

INSERT INTO B VALUES 1;
> update count: 1

-- row identifiers
SELECT A.ID, B.ID FROM A, B WHERE A._ROWID_ = B._ROWID_(+) ORDER BY A.ID;
> ID ID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

-- DECODE reuses its first argument
SELECT A.ID, B.ID FROM A, B WHERE A.ID = DECODE(B.ID(+), NULL, 0, 1) ORDER BY A.ID;
> ID ID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

-- an exposed name takes precedence over the target of a synonym
CREATE SYNONYM S FOR B;
> ok

SELECT A.ID, B.ID FROM A, B, S WHERE A.ID = B.ID(+) ORDER BY A.ID;
> ID ID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

DROP SYNONYM S;
> ok

-- a correlation column is not a constant with the same name
CREATE CONSTANT ID2 VALUE 1;
> ok

CREATE TABLE O(ID2 INT);
> ok

SELECT (SELECT COUNT(*) FROM A, B WHERE A.ID = B.ID(+) AND B.ID(+) = ID2) FROM O;
> exception FEATURE_NOT_SUPPORTED_1

DROP TABLE O;
> ok

-- a constant in a nested query
SELECT * FROM (SELECT A.ID, B.ID BID FROM A, B WHERE A.ID = B.ID(+) AND B.ID(+) < ID2) ORDER BY ID;
> ID BID
> -- ----
> 1  null
> 2  null
> rows (ordered): 2

SELECT (SELECT COUNT(B.ID) FROM A, B WHERE A.ID = B.ID(+) AND B.ID(+) < ID2) FROM DUAL;
>> 0

DROP CONSTANT ID2;
> ok

DROP TABLE A, B;
> ok

CREATE TABLE A(ID INT);
> ok

CREATE TABLE B(ID INT);
> ok

-- predicates with a subquery, like ORA-01799
SELECT A.ID FROM A, B WHERE B.ID(+) = (SELECT MAX(ID) FROM A);
> exception FEATURE_NOT_SUPPORTED_1

SELECT A.ID FROM A, B WHERE B.ID(+) = CASE WHEN EXISTS(SELECT 1 FROM DUAL WHERE A.ID = 1) THEN A.ID ELSE 0 END;
> exception FEATURE_NOT_SUPPORTED_1

SELECT A.ID FROM A, B WHERE B.ID(+) IN (SELECT ID FROM A);
> exception FEATURE_NOT_SUPPORTED_1

DROP TABLE A, B;
> ok

CREATE TABLE A(ID INT, K VARCHAR);
> ok

CREATE TABLE B(ID INT, ID2 INT, K VARCHAR);
> ok

CREATE TABLE C(ID INT);
> ok

INSERT INTO A VALUES (1, 'X'), (2, 'Y');
> update count: 2

INSERT INTO B VALUES (1, 10, 'X');
> update count: 1

INSERT INTO C VALUES 10;
> update count: 1

-- (+) is missing in one of the join predicates, so this is an inner join
SELECT A.ID FROM A, B WHERE A.ID = B.ID(+) AND A.K = NVL(B.K, A.K);
>> 1

-- not a comparison of the two tables, so it filters the outer join result
SELECT A.ID FROM A, B WHERE A.ID = B.ID(+) AND COALESCE(B.ID, A.ID) IS NOT NULL ORDER BY A.ID;
> ID
> --
> 1
> 2
> rows (ordered): 2

-- items of an IN list are not compared with each other
SELECT A.ID FROM A, B WHERE A.ID = B.ID(+) AND 1 IN (A.ID, NVL(B.ID, 1)) ORDER BY A.ID;
> ID
> --
> 1
> 2
> rows (ordered): 2

SELECT A.ID FROM A, B WHERE A.ID = B.ID(+) AND A.ID IN (B.ID, 2) ORDER BY A.ID;
> ID
> --
> 1
> 2
> rows (ordered): 2

-- references in a quantified comparison
SELECT A.ID, B.ID FROM A, B, C WHERE B.ID(+) = CASE WHEN A.ID = ANY(C.ID - 9) THEN A.ID ELSE 0 END ORDER BY A.ID;
> ID ID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

SELECT A.ID, B.ID FROM A, B WHERE B.ID(+) = ANY(ARRAY[A.ID]) ORDER BY A.ID;
> ID ID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

-- parenthesized inner joins, their ON conditions are preserved
INSERT INTO C VALUES 20;
> update count: 1

SELECT A.ID, C.ID, B.ID FROM A JOIN (C JOIN B D ON C.ID = D.ID2) ON A.ID < C.ID - 8, B WHERE A.ID = B.ID(+);
> ID ID ID
> -- -- --
> 1  10 1
> rows: 1

-- the alias of a parenthesized join is preserved
SELECT A.ID, X.* FROM A JOIN (C JOIN B D ON C.ID = D.ID2) X ON A.ID = 1, B WHERE A.ID = B.ID(+);
> ID ID ID ID2 K
> -- -- -- --- -
> 1  10 1  10  X
> rows: 1

DELETE FROM C WHERE ID = 20;
> update count: 1

SELECT A.ID FROM A JOIN (C LEFT JOIN C D ON C.ID = D.ID) ON A.ID < C.ID, B WHERE A.ID = B.ID(+);
> exception FEATURE_NOT_SUPPORTED_1

-- joined with two tables, both predicates restrict the rows
INSERT INTO B VALUES (2, 99, 'Y'), (1, 98, 'Z');
> update count: 2

SELECT A.ID, B.ID2 FROM A, B, C WHERE B.ID(+) = A.ID AND B.ID2(+) = C.ID ORDER BY A.ID;
> ID ID2
> -- ----
> 1  10
> 2  null
> rows (ordered): 2

DELETE FROM B WHERE ID2 > 10;
> update count: 2

-- joined with two tables
SELECT A.ID, B.ID FROM A, B, C WHERE B.ID(+) = A.ID AND B.ID2(+) = C.ID ORDER BY A.ID;
> ID ID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

CREATE SCHEMA S;
> ok

CREATE CONSTANT S.ONE VALUE 1;
> ok

SELECT A.ID, B.ID FROM A, B WHERE A.ID = B.ID(+) AND B.ID(+) = S.ONE ORDER BY A.ID;
> ID ID
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

-- a column of an outer query named like a datetime function
CREATE TABLE O("SYSDATE" INT);
> ok

INSERT INTO O VALUES 1;
> update count: 1

SELECT (SELECT COUNT(*) FROM A, B WHERE A.ID = B.ID(+) AND B.ID(+) = SYSDATE) FROM O;
> exception FEATURE_NOT_SUPPORTED_1

SELECT 1 AS "SYSDATE" FROM DUAL GROUP BY 1
    HAVING (SELECT COUNT(*) FROM A, B WHERE A.ID = B.ID(+) AND B.ID(+) = SYSDATE) > 0;
> exception FEATURE_NOT_SUPPORTED_1

SELECT 1 WHERE X = Y(+);
> exception COLUMN_NOT_FOUND_1

DROP SCHEMA S CASCADE;
> ok

DROP TABLE A, B, C, O;
> ok

-- columns named as non-keywords
SET NON_KEYWORDS YEAR, KEY;
> ok

CREATE TABLE A(ID INT);
> ok

CREATE TABLE B(YEAR INT, KEY INT);
> ok

INSERT INTO A VALUES 1, 2;
> update count: 2

INSERT INTO B VALUES (1, 1);
> update count: 1

SELECT ID, YEAR FROM A, B WHERE ID = YEAR(+) AND ID = KEY(+) ORDER BY ID;
> ID YEAR
> -- ----
> 1  1
> 2  null
> rows (ordered): 2

DROP TABLE A, B;
> ok

SET NON_KEYWORDS;
> ok

SET MODE Regular;
> ok

SELECT * FROM DEPT D, EMP E WHERE D.ID = E.DEPT_ID(+);
> exception SCHEMA_NOT_FOUND_1

DROP TABLE DEPT, EMP, PHONE;
> ok
