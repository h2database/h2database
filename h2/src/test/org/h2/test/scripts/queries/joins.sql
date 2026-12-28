-- Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
-- and the EPL 1.0 (https://h2database.com/html/license.html).
-- Initial Developer: H2 Group
--

create table a(a int) as select 1;
> ok

create table b(b int) as select 1;
> ok

create table c(c int) as select x from system_range(1, 2);
> ok

select * from a inner join b on a=b right outer join c on c=a;
> A    B    C
> ---- ---- -
> 1    1    1
> null null 2
> rows: 2

select * from c left outer join (a inner join b on b=a) on c=a;
> C A    B
> - ---- ----
> 1 1    1
> 2 null null
> rows: 2

select * from c left outer join a on c=a inner join b on b=a;
> C A B
> - - -
> 1 1 1
> rows: 1

drop table a, b, c;
> ok

create table test(a int, b int) as select x, x from system_range(1, 100);
> ok

-- the table t1 should be processed first
explain select * from test t2, test t1 where t1.a=1 and t1.b = t2.b;
>> SELECT "T2"."A", "T2"."B", "T1"."A", "T1"."B" FROM "PUBLIC"."TEST" "T1" /* PUBLIC.TEST.tableScan */ /* WHERE T1.A = 1 */ INNER JOIN "PUBLIC"."TEST" "T2" /* PUBLIC.TEST.tableScan */ ON 1=1 WHERE ("T1"."A" = 1) AND ("T1"."B" = "T2"."B")

explain select * from test t1, test t2 where t1.a=1 and t1.b = t2.b;
>> SELECT "T1"."A", "T1"."B", "T2"."A", "T2"."B" FROM "PUBLIC"."TEST" "T1" /* PUBLIC.TEST.tableScan */ /* WHERE T1.A = 1 */ INNER JOIN "PUBLIC"."TEST" "T2" /* PUBLIC.TEST.tableScan */ ON 1=1 WHERE ("T1"."A" = 1) AND ("T1"."B" = "T2"."B")

drop table test;
> ok

create table test(id identity) as select x from system_range(1, 4);
> ok

select a.id from test a inner join test b on a.id > b.id and b.id < 3 group by a.id;
> ID
> --
> 2
> 3
> 4
> rows: 3

drop table test;
> ok

select * from system_range(1, 3) t1 inner join system_range(2, 3) t2 inner join system_range(1, 2) t3 on t3.x=t2.x on t1.x=t2.x;
> X X X
> - - -
> 2 2 2
> rows: 1

CREATE TABLE PARENT(ID INT PRIMARY KEY);
> ok

CREATE TABLE CHILD(ID INT PRIMARY KEY);
> ok

INSERT INTO PARENT VALUES(1);
> update count: 1

SELECT * FROM PARENT P LEFT OUTER JOIN CHILD C ON C.PARENTID=P.ID;
> exception COLUMN_NOT_FOUND_1

DROP TABLE PARENT, CHILD;
> ok

create table t1 (i int);
> ok

create table t2 (i int);
> ok

create table t3 (i int);
> ok

select a.i from t1 a inner join (select a.i from t2 a inner join (select i from t3) b on a.i=b.i) b on a.i=b.i;
> I
> -
> rows: 0

insert into t1 values (1);
> update count: 1

insert into t2 values (1);
> update count: 1

insert into t3 values (1);
> update count: 1

select a.i from t1 a inner join (select a.i from t2 a inner join (select i from t3) b on a.i=b.i) b on a.i=b.i;
> I
> -
> 1
> rows: 1

drop table t1, t2, t3;
> ok

CREATE TABLE TESTA(ID IDENTITY);
> ok

CREATE TABLE TESTB(ID IDENTITY);
> ok

explain SELECT TESTA.ID A, TESTB.ID B FROM TESTA, TESTB ORDER BY TESTA.ID, TESTB.ID;
>> SELECT "TESTA"."ID" AS "A", "TESTB"."ID" AS "B" FROM "PUBLIC"."TESTA" /* PUBLIC.PRIMARY_KEY_4 */ INNER JOIN "PUBLIC"."TESTB" /* PUBLIC.TESTB.tableScan */ ON 1=1 ORDER BY 1, 2 /* index sorted: 1 of 2 columns */

DROP TABLE IF EXISTS TESTA, TESTB;
> ok

create table one (id int primary key);
> ok

create table two (id int primary key, val date);
> ok

insert into one values(0);
> update count: 1

insert into one values(1);
> update count: 1

insert into one values(2);
> update count: 1

insert into two values(0, null);
> update count: 1

insert into two values(1, DATE'2006-01-01');
> update count: 1

insert into two values(2, DATE'2006-07-01');
> update count: 1

insert into two values(3, null);
> update count: 1

select * from one;
> ID
> --
> 0
> 1
> 2
> rows: 3

select * from two;
> ID VAL
> -- ----------
> 0  null
> 1  2006-01-01
> 2  2006-07-01
> 3  null
> rows: 4

-- Query #1: should return one row
-- okay
select * from one natural join two left join two three on
one.id=three.id left join one four on two.id=four.id where three.val
is null;
> ID VAL  ID VAL  ID
> -- ---- -- ---- --
> 0  null 0  null 0
> rows: 1

-- Query #2: should return one row
-- okay
select * from one natural join two left join two three on
one.id=three.id left join one four on two.id=four.id where
three.val>=DATE'2006-07-01';
> ID VAL        ID VAL        ID
> -- ---------- -- ---------- --
> 2  2006-07-01 2  2006-07-01 2
> rows: 1

-- Query #3: should return the union of #1 and #2
select * from one natural join two left join two three on
one.id=three.id left join one four on two.id=four.id where three.val
is null or three.val>=DATE'2006-07-01';
> ID VAL        ID VAL        ID
> -- ---------- -- ---------- --
> 0  null       0  null       0
> 2  2006-07-01 2  2006-07-01 2
> rows: 2

explain select * from one natural join two left join two three on
one.id=three.id left join one four on two.id=four.id where three.val
is null or three.val>=DATE'2006-07-01';
>> SELECT "PUBLIC"."ONE"."ID", "PUBLIC"."TWO"."VAL", "THREE"."ID", "THREE"."VAL", "FOUR"."ID" FROM "PUBLIC"."ONE" /* PUBLIC.ONE.tableScan */ INNER JOIN "PUBLIC"."TWO" /* PUBLIC.PRIMARY_KEY_14: ID = PUBLIC.ONE.ID */ ON 1=1 /* WHERE PUBLIC.ONE.ID = PUBLIC.TWO.ID */ LEFT OUTER JOIN "PUBLIC"."TWO" "THREE" /* PUBLIC.PRIMARY_KEY_14: ID = ONE.ID */ ON "ONE"."ID" = "THREE"."ID" LEFT OUTER JOIN "PUBLIC"."ONE" "FOUR" /* PUBLIC.PRIMARY_KEY_1: ID = TWO.ID */ ON "TWO"."ID" = "FOUR"."ID" WHERE ("PUBLIC"."ONE"."ID" = "PUBLIC"."TWO"."ID") AND (("THREE"."VAL" IS NULL) OR ("THREE"."VAL" >= DATE '2006-07-01'))

-- Query #4: same as #3, but the joins have been manually re-ordered
-- Correct result set, same as expected for #3.
select * from one natural join two left join one four on
two.id=four.id left join two three on one.id=three.id where three.val
is null or three.val>=DATE'2006-07-01';
> ID VAL        ID ID VAL
> -- ---------- -- -- ----------
> 0  null       0  0  null
> 2  2006-07-01 2  2  2006-07-01
> rows: 2

drop table one;
> ok

drop table two;
> ok

create table test1 (id int primary key);
> ok

create table test2 (id int primary key);
> ok

create table test3 (id int primary key);
> ok

insert into test1 values(1);
> update count: 1

insert into test2 values(1);
> update count: 1

insert into test3 values(1);
> update count: 1

select * from test1
inner join test2 on test1.id=test2.id left
outer join test3 on test2.id=test3.id
where test3.id is null;
> ID ID ID
> -- -- --
> rows: 0

explain select * from test1
inner join test2 on test1.id=test2.id left
outer join test3 on test2.id=test3.id
where test3.id is null;
>> SELECT "PUBLIC"."TEST1"."ID", "PUBLIC"."TEST2"."ID", "PUBLIC"."TEST3"."ID" FROM "PUBLIC"."TEST1" /* PUBLIC.TEST1.tableScan */ INNER JOIN "PUBLIC"."TEST2" /* PUBLIC.PRIMARY_KEY_4C: ID = TEST1.ID */ ON 1=1 /* WHERE TEST1.ID = TEST2.ID */ LEFT OUTER JOIN "PUBLIC"."TEST3" /* PUBLIC.PRIMARY_KEY_4C0: ID = TEST2.ID */ ON "TEST2"."ID" = "TEST3"."ID" WHERE ("TEST3"."ID" IS NULL) AND ("TEST1"."ID" = "TEST2"."ID")

insert into test1 select x from system_range(2, 1000);
> update count: 999

select * from test1
inner join test2 on test1.id=test2.id
left outer join test3 on test2.id=test3.id
where test3.id is null;
> ID ID ID
> -- -- --
> rows: 0

explain select * from test1
inner join test2 on test1.id=test2.id
left outer join test3 on test2.id=test3.id
where test3.id is null;
>> SELECT "PUBLIC"."TEST1"."ID", "PUBLIC"."TEST2"."ID", "PUBLIC"."TEST3"."ID" FROM "PUBLIC"."TEST2" /* PUBLIC.TEST2.tableScan */ LEFT OUTER JOIN "PUBLIC"."TEST3" /* PUBLIC.PRIMARY_KEY_4C0: ID = TEST2.ID */ ON "TEST2"."ID" = "TEST3"."ID" INNER JOIN "PUBLIC"."TEST1" /* PUBLIC.PRIMARY_KEY_4: ID = TEST2.ID */ ON 1=1 WHERE ("TEST3"."ID" IS NULL) AND ("TEST1"."ID" = "TEST2"."ID")

SELECT TEST1.ID, TEST2.ID, TEST3.ID
FROM TEST2
LEFT OUTER JOIN TEST3 ON TEST2.ID = TEST3.ID
INNER JOIN TEST1
WHERE TEST3.ID IS NULL AND TEST1.ID = TEST2.ID;
> ID ID ID
> -- -- --
> rows: 0

drop table test1;
> ok

drop table test2;
> ok

drop table test3;
> ok

create table left_hand (id int primary key);
> ok

create table right_hand (id int primary key);
> ok

insert into left_hand values(0);
> update count: 1

insert into left_hand values(1);
> update count: 1

insert into right_hand values(0);
> update count: 1

-- h2, postgresql, mysql, derby, hsqldb: 2
select * from left_hand left outer join right_hand on left_hand.id=right_hand.id;
> ID ID
> -- ----
> 0  0
> 1  null
> rows: 2

-- h2, postgresql, mysql, derby, hsqldb: 2
select * from left_hand left join right_hand on left_hand.id=right_hand.id;
> ID ID
> -- ----
> 0  0
> 1  null
> rows: 2

-- h2: 1 (2 cols); postgresql, mysql: 1 (1 col); derby, hsqldb: no natural join
select * from left_hand natural join right_hand;
> ID
> --
> 0
> rows: 1

-- h2, postgresql, mysql, derby, hsqldb: 1
select * from left_hand left outer join right_hand on left_hand.id=right_hand.id where left_hand.id=1;
> ID ID
> -- ----
> 1  null
> rows: 1

-- h2, postgresql, mysql, derby, hsqldb: 1
select * from left_hand left join right_hand on left_hand.id=right_hand.id where left_hand.id=1;
> ID ID
> -- ----
> 1  null
> rows: 1

-- h2: 0 (2 cols); postgresql, mysql: 0 (1 col); derby, hsqldb: no natural join
select * from left_hand natural join right_hand where left_hand.id=1;
> ID
> --
> rows: 0

-- !!! h2: 1; postgresql, mysql, hsqldb: 0; derby: exception
select * from left_hand left outer join right_hand on left_hand.id=right_hand.id where left_hand.id=1 having right_hand.id=2;
> ID ID
> -- --
> rows: 0

-- !!! h2: 1; postgresql, mysql, hsqldb: 0; derby: exception
select * from left_hand left join right_hand on left_hand.id=right_hand.id where left_hand.id=1 having right_hand.id=2;
> ID ID
> -- --
> rows: 0

-- h2: 0 (2 cols); postgresql: 0 (1 col), mysql: exception; derby, hsqldb: no natural join
select * from left_hand natural join right_hand where left_hand.id=1 having right_hand.id=2;
> exception MUST_GROUP_BY_COLUMN_1

-- h2, mysql, hsqldb: 0 rows; postgresql, derby: exception
select * from left_hand left outer join right_hand on left_hand.id=right_hand.id where left_hand.id=1 group by left_hand.id having right_hand.id=2;
> ID ID
> -- --
> rows: 0

-- h2, mysql, hsqldb: 0 rows; postgresql, derby: exception
select * from left_hand left join right_hand on left_hand.id=right_hand.id where left_hand.id=1 group by left_hand.id having right_hand.id=2;
> ID ID
> -- --
> rows: 0

-- h2: 0 rows; postgresql, mysql: exception; derby, hsqldb: no natural join
select * from left_hand natural join right_hand where left_hand.id=1 group by left_hand.id having right_hand.id=2;
> ID
> --
> rows: 0

drop table right_hand;
> ok

drop table left_hand;
> ok

--- complex join ---------------------------------------------------------------------------------------------
CREATE TABLE T1(ID INT PRIMARY KEY, NAME VARCHAR(255));
> ok

CREATE TABLE T2(ID INT PRIMARY KEY, NAME VARCHAR(255));
> ok

CREATE TABLE T3(ID INT PRIMARY KEY, NAME VARCHAR(255));
> ok

INSERT INTO T1 VALUES(1, 'Hello');
> update count: 1

INSERT INTO T1 VALUES(2, 'World');
> update count: 1

INSERT INTO T1 VALUES(3, 'Peace');
> update count: 1

INSERT INTO T2 VALUES(1, 'Hello');
> update count: 1

INSERT INTO T2 VALUES(2, 'World');
> update count: 1

INSERT INTO T3 VALUES(1, 'Hello');
> update count: 1

SELECT * FROM t1 left outer join t2 on t1.id=t2.id;
> ID NAME  ID   NAME
> -- ----- ---- -----
> 1  Hello 1    Hello
> 2  World 2    World
> 3  Peace null null
> rows: 3

SELECT * FROM t1 left outer join t2 on t1.id=t2.id left outer join t3 on t1.id=t3.id;
> ID NAME  ID   NAME  ID   NAME
> -- ----- ---- ----- ---- -----
> 1  Hello 1    Hello 1    Hello
> 2  World 2    World null null
> 3  Peace null null  null null
> rows: 3

SELECT * FROM t1 left outer join t2 on t1.id=t2.id inner join t3 on t1.id=t3.id;
> ID NAME  ID NAME  ID NAME
> -- ----- -- ----- -- -----
> 1  Hello 1  Hello 1  Hello
> rows: 1

drop table t1;
> ok

drop table t2;
> ok

drop table t3;
> ok

CREATE TABLE TEST(ID INT PRIMARY KEY, parent int, sid int);
> ok

create index idx_p on test(sid);
> ok

insert into test select x, x, x from system_range(0,20);
> update count: 21

select * from test l0 inner join test l1 on l0.sid=l1.sid, test l3 where l0.sid=l3.parent;
> ID PARENT SID ID PARENT SID ID PARENT SID
> -- ------ --- -- ------ --- -- ------ ---
> 0  0      0   0  0      0   0  0      0
> 1  1      1   1  1      1   1  1      1
> 10 10     10  10 10     10  10 10     10
> 11 11     11  11 11     11  11 11     11
> 12 12     12  12 12     12  12 12     12
> 13 13     13  13 13     13  13 13     13
> 14 14     14  14 14     14  14 14     14
> 15 15     15  15 15     15  15 15     15
> 16 16     16  16 16     16  16 16     16
> 17 17     17  17 17     17  17 17     17
> 18 18     18  18 18     18  18 18     18
> 19 19     19  19 19     19  19 19     19
> 2  2      2   2  2      2   2  2      2
> 20 20     20  20 20     20  20 20     20
> 3  3      3   3  3      3   3  3      3
> 4  4      4   4  4      4   4  4      4
> 5  5      5   5  5      5   5  5      5
> 6  6      6   6  6      6   6  6      6
> 7  7      7   7  7      7   7  7      7
> 8  8      8   8  8      8   8  8      8
> 9  9      9   9  9      9   9  9      9
> rows: 21

select * from
test l0
inner join test l1 on l0.sid=l1.sid
inner join test l2 on l0.sid=l2.id,
test l5
inner join test l3 on l5.sid=l3.sid
inner join test l4 on l5.sid=l4.id
where l2.id is not null
and l0.sid=l5.parent;
> ID PARENT SID ID PARENT SID ID PARENT SID ID PARENT SID ID PARENT SID ID PARENT SID
> -- ------ --- -- ------ --- -- ------ --- -- ------ --- -- ------ --- -- ------ ---
> 0  0      0   0  0      0   0  0      0   0  0      0   0  0      0   0  0      0
> 1  1      1   1  1      1   1  1      1   1  1      1   1  1      1   1  1      1
> 10 10     10  10 10     10  10 10     10  10 10     10  10 10     10  10 10     10
> 11 11     11  11 11     11  11 11     11  11 11     11  11 11     11  11 11     11
> 12 12     12  12 12     12  12 12     12  12 12     12  12 12     12  12 12     12
> 13 13     13  13 13     13  13 13     13  13 13     13  13 13     13  13 13     13
> 14 14     14  14 14     14  14 14     14  14 14     14  14 14     14  14 14     14
> 15 15     15  15 15     15  15 15     15  15 15     15  15 15     15  15 15     15
> 16 16     16  16 16     16  16 16     16  16 16     16  16 16     16  16 16     16
> 17 17     17  17 17     17  17 17     17  17 17     17  17 17     17  17 17     17
> 18 18     18  18 18     18  18 18     18  18 18     18  18 18     18  18 18     18
> 19 19     19  19 19     19  19 19     19  19 19     19  19 19     19  19 19     19
> 2  2      2   2  2      2   2  2      2   2  2      2   2  2      2   2  2      2
> 20 20     20  20 20     20  20 20     20  20 20     20  20 20     20  20 20     20
> 3  3      3   3  3      3   3  3      3   3  3      3   3  3      3   3  3      3
> 4  4      4   4  4      4   4  4      4   4  4      4   4  4      4   4  4      4
> 5  5      5   5  5      5   5  5      5   5  5      5   5  5      5   5  5      5
> 6  6      6   6  6      6   6  6      6   6  6      6   6  6      6   6  6      6
> 7  7      7   7  7      7   7  7      7   7  7      7   7  7      7   7  7      7
> 8  8      8   8  8      8   8  8      8   8  8      8   8  8      8   8  8      8
> 9  9      9   9  9      9   9  9      9   9  9      9   9  9      9   9  9      9
> rows: 21

DROP TABLE IF EXISTS TEST;
> ok

--- joins ----------------------------------------------------------------------------------------------------
create table t1(id int, name varchar);
> ok

insert into t1 values(1, 'hi'), (2, 'world');
> update count: 2

create table t2(id int, name varchar);
> ok

insert into t2 values(1, 'Hallo'), (3, 'Welt');
> update count: 2

select * from t1 join t2 on t1.id=t2.id;
> ID NAME ID NAME
> -- ---- -- -----
> 1  hi   1  Hallo
> rows: 1

select * from t1 left join t2 on t1.id=t2.id;
> ID NAME  ID   NAME
> -- ----- ---- -----
> 1  hi    1    Hallo
> 2  world null null
> rows: 2

select * from t1 right join t2 on t1.id=t2.id;
> ID   NAME ID NAME
> ---- ---- -- -----
> 1    hi   1  Hallo
> null null 3  Welt
> rows: 2

select * from t1 cross join t2;
> ID NAME  ID NAME
> -- ----- -- -----
> 1  hi    1  Hallo
> 1  hi    3  Welt
> 2  world 1  Hallo
> 2  world 3  Welt
> rows: 4

select * from t1 natural join t2;
> ID NAME
> -- ----
> rows: 0

explain select * from t1 natural join t2;
>> SELECT "PUBLIC"."T1"."ID", "PUBLIC"."T1"."NAME" FROM "PUBLIC"."T1" /* PUBLIC.T1.tableScan */ INNER JOIN "PUBLIC"."T2" /* PUBLIC.T2.tableScan */ ON 1=1 WHERE ("PUBLIC"."T1"."ID" = "PUBLIC"."T2"."ID") AND ("PUBLIC"."T1"."NAME" = "PUBLIC"."T2"."NAME")

drop table t1;
> ok

drop table t2;
> ok

create table customer(customerid int, customer_name varchar);
> ok

insert into customer values(0, 'Acme');
> update count: 1

create table invoice(customerid int, invoiceid int, invoice_text varchar);
> ok

insert into invoice values(0, 1, 'Soap'), (0, 2, 'More Soap');
> update count: 2

create table INVOICE_LINE(line_id int, invoiceid int, customerid int, line_text varchar);
> ok

insert into INVOICE_LINE values(10, 1, 0, 'Super Soap'), (20, 1, 0, 'Regular Soap');
> update count: 2

select * from customer c natural join invoice i natural join INVOICE_LINE l;
> CUSTOMERID CUSTOMER_NAME INVOICEID INVOICE_TEXT LINE_ID LINE_TEXT
> ---------- ------------- --------- ------------ ------- ------------
> 0          Acme          1         Soap         10      Super Soap
> 0          Acme          1         Soap         20      Regular Soap
> rows: 2

explain select * from customer c natural join invoice i natural join INVOICE_LINE l;
>> SELECT "C"."CUSTOMERID", "C"."CUSTOMER_NAME", "I"."INVOICEID", "I"."INVOICE_TEXT", "L"."LINE_ID", "L"."LINE_TEXT" FROM "PUBLIC"."INVOICE" "I" /* PUBLIC.INVOICE.tableScan */ INNER JOIN "PUBLIC"."INVOICE_LINE" "L" /* PUBLIC.INVOICE_LINE.tableScan */ ON 1=1 /* WHERE I.INVOICEID = L.INVOICEID */ INNER JOIN "PUBLIC"."CUSTOMER" "C" /* PUBLIC.CUSTOMER.tableScan */ ON 1=1 WHERE ("C"."CUSTOMERID" = "I"."CUSTOMERID") AND ("C"."CUSTOMERID" = "L"."CUSTOMERID") AND ("I"."INVOICEID" = "L"."INVOICEID")

select c.*, i.*, l.* from customer c natural join invoice i natural join INVOICE_LINE l;
> CUSTOMERID CUSTOMER_NAME CUSTOMERID INVOICEID INVOICE_TEXT LINE_ID INVOICEID CUSTOMERID LINE_TEXT
> ---------- ------------- ---------- --------- ------------ ------- --------- ---------- ------------
> 0          Acme          0          1         Soap         10      1         0          Super Soap
> 0          Acme          0          1         Soap         20      1         0          Regular Soap
> rows: 2

explain select c.*, i.*, l.* from customer c natural join invoice i natural join INVOICE_LINE l;
>> SELECT "C"."CUSTOMERID", "C"."CUSTOMER_NAME", "I"."CUSTOMERID", "I"."INVOICEID", "I"."INVOICE_TEXT", "L"."LINE_ID", "L"."INVOICEID", "L"."CUSTOMERID", "L"."LINE_TEXT" FROM "PUBLIC"."INVOICE" "I" /* PUBLIC.INVOICE.tableScan */ INNER JOIN "PUBLIC"."INVOICE_LINE" "L" /* PUBLIC.INVOICE_LINE.tableScan */ ON 1=1 /* WHERE I.INVOICEID = L.INVOICEID */ INNER JOIN "PUBLIC"."CUSTOMER" "C" /* PUBLIC.CUSTOMER.tableScan */ ON 1=1 WHERE ("C"."CUSTOMERID" = "I"."CUSTOMERID") AND ("C"."CUSTOMERID" = "L"."CUSTOMERID") AND ("I"."INVOICEID" = "L"."INVOICEID")

drop table customer;
> ok

drop table invoice;
> ok

drop table INVOICE_LINE;
> ok

--- outer joins ----------------------------------------------------------------------------------------------
CREATE TABLE PARENT(ID INT, NAME VARCHAR(20));
> ok

CREATE TABLE CHILD(ID INT, PARENTID INT, NAME VARCHAR(20));
> ok

INSERT INTO PARENT VALUES(1, 'Sue');
> update count: 1

INSERT INTO PARENT VALUES(2, 'Joe');
> update count: 1

INSERT INTO CHILD VALUES(100, 1, 'Simon');
> update count: 1

INSERT INTO CHILD VALUES(101, 1, 'Sabine');
> update count: 1

SELECT * FROM PARENT P INNER JOIN CHILD C ON P.ID = C.PARENTID;
> ID NAME ID  PARENTID NAME
> -- ---- --- -------- ------
> 1  Sue  100 1        Simon
> 1  Sue  101 1        Sabine
> rows: 2

SELECT * FROM PARENT P LEFT OUTER JOIN CHILD C ON P.ID = C.PARENTID;
> ID NAME ID   PARENTID NAME
> -- ---- ---- -------- ------
> 1  Sue  100  1        Simon
> 1  Sue  101  1        Sabine
> 2  Joe  null null     null
> rows: 3

SELECT * FROM CHILD C RIGHT OUTER JOIN PARENT P ON P.ID = C.PARENTID;
> ID   PARENTID NAME   ID NAME
> ---- -------- ------ -- ----
> 100  1        Simon  1  Sue
> 101  1        Sabine 1  Sue
> null null     null   2  Joe
> rows: 3

DROP TABLE PARENT;
> ok

DROP TABLE CHILD;
> ok

CREATE TABLE A(A1 INT, A2 INT);
> ok

INSERT INTO A VALUES (1, 2);
> update count: 1

CREATE TABLE B(B1 INT, B2 INT);
> ok

INSERT INTO B VALUES (1, 2);
> update count: 1

CREATE TABLE C(B1 INT, C1 INT);
> ok

INSERT INTO C VALUES (1, 2);
> update count: 1

SELECT * FROM A LEFT JOIN B ON TRUE;
> A1 A2 B1 B2
> -- -- -- --
> 1  2  1  2
> rows: 1

SELECT A.A1, A.A2, B.B1, B.B2 FROM A RIGHT JOIN B ON TRUE;
> A1 A2 B1 B2
> -- -- -- --
> 1  2  1  2
> rows: 1

-- this syntax without ON or USING in not standard
SELECT * FROM A LEFT JOIN B;
> A1 A2 B1 B2
> -- -- -- --
> 1  2  1  2
> rows: 1

-- this syntax without ON or USING in not standard
SELECT A.A1, A.A2, B.B1, B.B2 FROM A RIGHT JOIN B;
> A1 A2 B1 B2
> -- -- -- --
> 1  2  1  2
> rows: 1

SELECT * FROM A LEFT JOIN B ON TRUE NATURAL JOIN C;
> A1 A2 B1 B2 C1
> -- -- -- -- --
> 1  2  1  2  2
> rows: 1

SELECT A.A1, A.A2, B.B1, B.B2, C.C1 FROM A RIGHT JOIN B ON TRUE NATURAL JOIN C;
> A1 A2 B1 B2 C1
> -- -- -- -- --
> 1  2  1  2  2
> rows: 1

-- this syntax without ON or USING in not standard
SELECT * FROM A LEFT JOIN B NATURAL JOIN C;
> A1 A2 B1 B2 C1
> -- -- -- -- --
> 1  2  1  2  2
> rows: 1

-- this syntax without ON or USING in not standard
SELECT A.A1, A.A2, B.B1, B.B2, C.C1 FROM A RIGHT JOIN B NATURAL JOIN C;
> A1 A2 B1 B2 C1
> -- -- -- -- --
> 1  2  1  2  2
> rows: 1

DROP TABLE A;
> ok

DROP TABLE B;
> ok

DROP TABLE C;
> ok

CREATE TABLE T1(X1 INT);
> ok

CREATE TABLE T2(X2 INT);
> ok

CREATE TABLE T3(X3 INT);
> ok

CREATE TABLE T4(X4 INT);
> ok

CREATE TABLE T5(X5 INT);
> ok

INSERT INTO T1 VALUES (1);
> update count: 1

INSERT INTO T1 VALUES (NULL);
> update count: 1

INSERT INTO T2 VALUES (1);
> update count: 1

INSERT INTO T2 VALUES (NULL);
> update count: 1

INSERT INTO T3 VALUES (1);
> update count: 1

INSERT INTO T3 VALUES (NULL);
> update count: 1

INSERT INTO T4 VALUES (1);
> update count: 1

INSERT INTO T4 VALUES (NULL);
> update count: 1

INSERT INTO T5 VALUES (1);
> update count: 1

INSERT INTO T5 VALUES (NULL);
> update count: 1

SELECT T1.X1, T2.X2, T3.X3, T4.X4, T5.X5 FROM (
    T1 INNER JOIN (
        T2 LEFT OUTER JOIN (
            T3 INNER JOIN T4 ON T3.X3 = T4.X4
        ) ON T2.X2 = T4.X4
    ) ON T1.X1 = T2.X2
) INNER JOIN T5 ON T2.X2 = T5.X5;
> X1 X2 X3 X4 X5
> -- -- -- -- --
> 1  1  1  1  1
> rows: 1

DROP TABLE T1, T2, T3, T4, T5;
> ok

CREATE TABLE A(X INT);
> ok

CREATE TABLE B(Y INT);
> ok

CREATE TABLE C(Z INT);
> ok

SELECT A.X FROM A JOIN B ON A.X = B.Y AND B.Y >= COALESCE((SELECT Z FROM C FETCH FIRST ROW ONLY), 0);
> X
> -
> rows: 0

DROP TABLE A, B, C;
> ok

CREATE TABLE TEST(A INT PRIMARY KEY);
> ok

SELECT * FROM TEST X LEFT OUTER JOIN TEST Y ON Y.A = X.A || '1';
> A A
> - -
> rows: 0

DROP TABLE TEST;
> ok

CREATE TABLE T1(A INT, B INT) AS VALUES (1, 10), (2, 20), (4, 40), (6, 6), (7, 7);
> ok

CREATE TABLE T2(A INT, B INT) AS VALUES (1, 100), (2, 200), (5, 500), (6, 6), (8, 7);
> ok

SELECT T1.B, T2.B FROM T1 INNER JOIN T2 USING (A);
> B  B
> -- ---
> 10 100
> 20 200
> 6  6
> rows: 3

SELECT * FROM T1 INNER JOIN T2 USING (A);
> A B  B
> - -- ---
> 1 10 100
> 2 20 200
> 6 6  6
> rows: 3

SELECT * FROM T1 INNER JOIN T2 USING (B);
> B A A
> - - -
> 6 6 6
> 7 7 8
> rows: 2

SELECT T1.B, T2.B FROM T1 INNER JOIN T2 USING (A, B);
> B B
> - -
> 6 6
> rows: 1

SELECT * FROM T1 INNER JOIN T2 USING (B, A);
> B A
> - -
> 6 6
> rows: 1

-- Unqualified references to common columns of JOIN ... USING and NATURAL JOIN

SELECT A, T1.B, T2.B FROM T1 INNER JOIN T2 USING (A);
> A B  B
> - -- ---
> 1 10 100
> 2 20 200
> 6 6  6
> rows: 3

SELECT A FROM T1 LEFT JOIN T2 USING (A) ORDER BY A;
> A
> -
> 1
> 2
> 4
> 6
> 7
> rows (ordered): 5

SELECT A, T2.B FROM T1 RIGHT JOIN T2 USING (A) ORDER BY A;
> A B
> - ---
> 1 100
> 2 200
> 5 500
> 6 6
> 8 7
> rows (ordered): 5

SELECT A, T1.B FROM T1 JOIN T2 USING (A) WHERE A > 1 ORDER BY A;
> A B
> - --
> 2 20
> 6 6
> rows (ordered): 2

SELECT A, B FROM T1 NATURAL JOIN T2;
> A B
> - -
> 6 6
> rows: 1

-- Common column in a derived table must stay unambiguous when the derived
-- table is parsed again during optimization

SELECT T3.A, D.B FROM T1 T3 LEFT JOIN (SELECT A, T1.B FROM T1 JOIN T2 USING (A)) D ON T3.A = D.A ORDER BY T3.A;
> A B
> - ----
> 1 10
> 2 20
> 4 null
> 6 6
> 7 null
> rows (ordered): 5

-- NATURAL INNER, LEFT and RIGHT joins (common columns are A and B)

SELECT A, B FROM T1 NATURAL INNER JOIN T2;
> A B
> - -
> 6 6
> rows: 1

SELECT A, B FROM T1 NATURAL LEFT JOIN T2 ORDER BY A;
> A B
> - --
> 1 10
> 2 20
> 4 40
> 6 6
> 7 7
> rows (ordered): 5

SELECT * FROM T1 NATURAL LEFT OUTER JOIN T2 ORDER BY A;
> A B
> - --
> 1 10
> 2 20
> 4 40
> 6 6
> 7 7
> rows (ordered): 5

SELECT A, B FROM T1 NATURAL RIGHT JOIN T2 ORDER BY A;
> A B
> - ---
> 1 100
> 2 200
> 5 500
> 6 6
> 8 7
> rows (ordered): 5

SELECT * FROM T1 NATURAL RIGHT OUTER JOIN T2 ORDER BY A;
> A B
> - ---
> 1 100
> 2 200
> 5 500
> 6 6
> 8 7
> rows (ordered): 5

SELECT * FROM T1 NATURAL FULL JOIN T2;
> exception SYNTAX_ERROR_1

DROP TABLE T1, T2;
> ok

-- USING columns must be resolved against the whole left join chain

CREATE TABLE TA(A INT) AS VALUES 1, 3;
> ok

CREATE TABLE TB(B INT) AS VALUES 2, 4;
> ok

CREATE TABLE TC(A INT, B INT) AS VALUES (1, 2), (3, 4), (5, 6);
> ok

CREATE TABLE TD(A INT, C INT) AS VALUES (1, 7);
> ok

SELECT A, B FROM TA JOIN TC USING (A) JOIN TB USING (B) ORDER BY A;
> A B
> - -
> 1 2
> 3 4
> rows (ordered): 2

SELECT * FROM TA JOIN TC USING (A) JOIN TB USING (B) ORDER BY A;
> A B
> - -
> 1 2
> 3 4
> rows (ordered): 2

SELECT C FROM (TA JOIN TC USING (A)) JOIN TD USING (A);
>> 7

-- A is merged by the first USING and stays visible for the second one
SELECT A, C FROM TA JOIN TC USING (A) JOIN TD USING (A);
> A C
> - -
> 1 7
> rows: 1

-- A exists unmerged in both TA and TD
SELECT * FROM TA CROSS JOIN TD JOIN TC USING (A);
> exception AMBIGUOUS_COLUMN_NAME_1

SELECT * FROM TA JOIN TB USING (Z);
> exception COLUMN_NOT_FOUND_1

-- NATURAL JOIN matches common columns of the whole left join chain:
-- TC shares A with TA and B with TB

SELECT A, B FROM TA NATURAL JOIN TB NATURAL JOIN TC ORDER BY A;
> A B
> - -
> 1 2
> 3 4
> rows (ordered): 2

-- A is merged by the first NATURAL JOIN and stays visible for the second one
SELECT A, C FROM TA NATURAL JOIN TC NATURAL JOIN TD;
> A C
> - -
> 1 7
> rows: 1

-- A exists unmerged in both TA and TD
SELECT * FROM TA CROSS JOIN TD NATURAL JOIN TC;
> exception AMBIGUOUS_COLUMN_NAME_1

DROP TABLE TA, TB, TC, TD;
> ok

-- RIGHT JOIN common columns of a table that already has common columns of a previous join

CREATE TABLE TA(ID INT, K INT, X INT) AS VALUES (1, 5, 10), (2, 6, 20);
> ok

CREATE TABLE TB(K INT, Y INT) AS VALUES (5, 500);
> ok

CREATE TABLE TC(Z VARCHAR, ID INT) AS VALUES ('c1', 1), ('c3', 3);
> ok

CREATE TABLE TD(K INT, W INT) AS VALUES (6, 600), (7, 700);
> ok

SELECT ID, K, Z FROM TA LEFT JOIN TB USING (K) RIGHT JOIN TC USING (ID) ORDER BY Z;
> ID K    Z
> -- ---- --
> 1  5    c1
> 3  null c3
> rows (ordered): 2

SELECT * FROM TA LEFT JOIN TB USING (K) RIGHT JOIN TC USING (ID) ORDER BY Z;
> K    ID X    Y    Z
> ---- -- ---- ---- --
> 5    1  10   500  c1
> null 3  null null c3
> rows (ordered): 2

SELECT ID, K, Z FROM TA NATURAL LEFT JOIN TB NATURAL RIGHT JOIN TC ORDER BY Z;
> ID K    Z
> -- ---- --
> 1  5    c1
> 3  null c3
> rows (ordered): 2

SELECT ID, K, Z, W FROM TA RIGHT JOIN TC USING (ID) RIGHT JOIN TD USING (K) ORDER BY W;
> ID   K Z    W
> ---- - ---- ---
> null 6 null 600
> null 7 null 700
> rows (ordered): 2

DROP TABLE TA, TB, TC, TD;
> ok

-- Join on a common column of a previous RIGHT JOIN

CREATE TABLE TA(ID INT, K INT) AS VALUES (1, 5), (2, 6);
> ok

CREATE TABLE TC(ID INT, Z INT) AS VALUES (1, 10), (3, 30);
> ok

CREATE TABLE TD(ID INT, W INT) AS VALUES (3, 100), (9, 900);
> ok

SELECT ID, Z, W FROM TA RIGHT JOIN TC USING (ID) RIGHT JOIN TD USING (ID) ORDER BY W;
> ID Z    W
> -- ---- ---
> 3  30   100
> 9  null 900
> rows (ordered): 2

SELECT * FROM TA RIGHT JOIN TC USING (ID) RIGHT JOIN TD USING (ID) ORDER BY W;
> ID K    Z    W
> -- ---- ---- ---
> 3  null 30   100
> 9  null null 900
> rows (ordered): 2

SELECT ID, Z, W FROM TA RIGHT JOIN TC USING (ID) LEFT JOIN TD USING (ID) ORDER BY ID;
> ID Z  W
> -- -- ----
> 1  10 null
> 3  30 100
> rows (ordered): 2

SELECT ID, Z, W FROM TA RIGHT JOIN TC USING (ID) JOIN TD USING (ID);
> ID Z  W
> -- -- ---
> 3  30 100
> rows: 1

SELECT ID, Z, W FROM TA NATURAL RIGHT JOIN TC NATURAL RIGHT JOIN TD ORDER BY W;
> ID Z    W
> -- ---- ---
> 3  30   100
> 9  null 900
> rows (ordered): 2

SELECT ID, Z, W FROM TA NATURAL RIGHT JOIN TC NATURAL LEFT JOIN TD ORDER BY ID;
> ID Z  W
> -- -- ----
> 1  10 null
> 3  30 100
> rows (ordered): 2

DROP TABLE TA, TC, TD;
> ok

SELECT *
    FROM (VALUES(1, 'A'), (2, 'B')) T1(A, B)
    JOIN (VALUES(2, 'C'), (3, 'D')) T2(A, C) USING (A);
> A B C
> - - -
> 2 B C
> rows: 1

SELECT *
    FROM (VALUES(1, 'A'), (2, 'B')) T1(A, B)
    LEFT JOIN (VALUES(2, 'C'), (3, 'D')) T2(A, C) USING (A);
> A B C
> - - ----
> 1 A null
> 2 B C
> rows: 2

SELECT *
    FROM (VALUES(1, 'A'), (2, 'B')) T1(A, B)
    RIGHT JOIN (VALUES(2, 'C'), (3, 'D')) T2(A, C) USING (A);
> A B    C
> - ---- -
> 2 B    C
> 3 null D
> rows: 2

SELECT T1.*, T2.*
    FROM (VALUES(1, 'A'), (2, 'B')) T1(A, B)
    RIGHT JOIN (VALUES(2, 'C'), (3, 'D')) T2(A, C) USING (A);
> A    B    A C
> ---- ---- - -
> 2    B    2 C
> null null 3 D
> rows: 2

SELECT *
    FROM (VALUES(1, 'A'), (2, 'B')) T1(A, B)
    NATURAL JOIN (VALUES(2, 'C'), (3, 'D')) T2(A, C);
> A B C
> - - -
> 2 B C
> rows: 1

CREATE TABLE T1(A VARCHAR_IGNORECASE PRIMARY KEY, B VARCHAR) AS (VALUES ('a', 'A'), ('b', 'B'));
> ok

CREATE TABLE T2(A VARCHAR_IGNORECASE PRIMARY KEY, C VARCHAR) AS (VALUES ('B', 'C'), ('C', 'D'));
> ok

SELECT * FROM T1 RIGHT JOIN T2 USING (A);
> A B    C
> - ---- -
> C null D
> b B    C
> rows: 2

EXPLAIN SELECT * FROM T1 RIGHT JOIN T2 USING (A);
>> SELECT COALESCE("PUBLIC"."T1"."A", "PUBLIC"."T2"."A") AS "A", "PUBLIC"."T1"."B", "PUBLIC"."T2"."C" FROM "PUBLIC"."T2" /* PUBLIC.T2.tableScan */ LEFT OUTER JOIN "PUBLIC"."T1" /* PUBLIC.PRIMARY_KEY_A: A = PUBLIC.T2.A */ ON "PUBLIC"."T1"."A" = "PUBLIC"."T2"."A"

DROP TABLE T1, T2;
> ok

CREATE TABLE T1(A INT PRIMARY KEY, B VARCHAR) AS (VALUES (1, 'A'), (2, 'B'));
> ok

CREATE TABLE T2(A INT PRIMARY KEY, C VARCHAR) AS (VALUES (2, 'C'), (3, 'D'));
> ok

SELECT * FROM T1 RIGHT JOIN T2 USING (A);
> A B    C
> - ---- -
> 2 B    C
> 3 null D
> rows: 2

EXPLAIN SELECT * FROM T1 RIGHT JOIN T2 USING (A);
>> SELECT "PUBLIC"."T2"."A", "PUBLIC"."T1"."B", "PUBLIC"."T2"."C" FROM "PUBLIC"."T2" /* PUBLIC.T2.tableScan */ LEFT OUTER JOIN "PUBLIC"."T1" /* PUBLIC.PRIMARY_KEY_A: A = PUBLIC.T2.A */ ON "PUBLIC"."T1"."A" = "PUBLIC"."T2"."A"

SELECT * EXCEPT (T1.A) FROM T1 RIGHT JOIN T2 USING (A);
> B    C
> ---- -
> B    C
> null D
> rows: 2

SELECT * EXCEPT (T2.A) FROM T1 RIGHT JOIN T2 USING (A);
> B    C
> ---- -
> B    C
> null D
> rows: 2

DROP TABLE T1, T2;
> ok

CREATE SCHEMA S1;
> ok

CREATE SCHEMA S2;
> ok

CREATE TABLE S1.T(A VARCHAR_IGNORECASE, B INT) AS (VALUES ('a', 2));
> ok

CREATE TABLE S2.T(A VARCHAR_IGNORECASE, B INT) AS (VALUES ('A', 3));
> ok

SELECT * FROM S1.T RIGHT JOIN S2.T USING(A);
> A B B
> - - -
> a 2 3
> rows: 1

EXPLAIN SELECT * FROM S1.T RIGHT JOIN S2.T USING(A);
>> SELECT COALESCE("S1"."T"."A", "S2"."T"."A") AS "A", "S1"."T"."B", "S2"."T"."B" FROM "S2"."T" /* S2.T.tableScan */ LEFT OUTER JOIN "S1"."T" /* S1.T.tableScan */ ON "S1"."T"."A" = "S2"."T"."A"

DROP SCHEMA S1 CASCADE;
> ok

DROP SCHEMA S2 CASCADE;
> ok

CREATE TABLE T1(C1 INTEGER) AS VALUES 1, 2, 4;
> ok

CREATE TABLE T2(C2 INTEGER) AS VALUES 1, 3, 4;
> ok

CREATE TABLE T3(C3 INTEGER) AS VALUES 2, 3, 4;
> ok

SELECT * FROM T1 JOIN T2 LEFT JOIN T3 ON T2.C2 = T3.C3 ON T1.C1 = T2.C2;
> C1 C2 C3
> -- -- ----
> 1  1  null
> 4  4  4
> rows: 2

EXPLAIN SELECT * FROM T1 JOIN T2 LEFT JOIN T3 ON T2.C2 = T3.C3 ON T1.C1 = T2.C2;
>> SELECT "PUBLIC"."T1"."C1", "PUBLIC"."T2"."C2", "PUBLIC"."T3"."C3" FROM ( "PUBLIC"."T2" /* PUBLIC.T2.tableScan */ LEFT OUTER JOIN "PUBLIC"."T3" /* PUBLIC.T3.tableScan */ ON "T2"."C2" = "T3"."C3" ) INNER JOIN "PUBLIC"."T1" /* PUBLIC.T1.tableScan */ ON 1=1 WHERE "T1"."C1" = "T2"."C2"

SELECT * FROM T1 RIGHT JOIN T2 LEFT JOIN T3 ON T2.C2 = T3.C3 ON T1.C1 = T2.C2;
> C1   C2 C3
> ---- -- ----
> 1    1  null
> 4    4  4
> null 3  3
> rows: 3

EXPLAIN SELECT * FROM T1 RIGHT JOIN T2 LEFT JOIN T3 ON T2.C2 = T3.C3 ON T1.C1 = T2.C2;
>> SELECT "PUBLIC"."T1"."C1", "PUBLIC"."T2"."C2", "PUBLIC"."T3"."C3" FROM "PUBLIC"."T2" /* PUBLIC.T2.tableScan */ LEFT OUTER JOIN "PUBLIC"."T3" /* PUBLIC.T3.tableScan */ ON "T2"."C2" = "T3"."C3" LEFT OUTER JOIN "PUBLIC"."T1" /* PUBLIC.T1.tableScan */ ON "T1"."C1" = "T2"."C2"

DROP TABLE T1, T2, T3;
> ok

SELECT X.A, Y.B, Z.C
FROM (SELECT 1 A) X JOIN (
    (SELECT 1 B) Y JOIN (SELECT 1 C) Z ON Z.C = Y.B
) ON Y.B = X.A;
> A B C
> - - -
> 1 1 1
> rows: 1

EXPLAIN
WITH TEST(ID) AS (VALUES 1)
SELECT * FROM TEST A INNER JOIN TEST B ON TRUE LEFT OUTER JOIN TEST C ON C.ID = A.ID;
> PLAN
> -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------
> WITH "TEST"("ID") AS ( VALUES (1) ) SELECT "A"."ID", "B"."ID", "C"."ID" FROM "TEST" "A" /* VALUES (1) */ INNER JOIN "TEST" "B" /* VALUES (1) */ ON 1=1 LEFT OUTER JOIN "TEST" "C" /* VALUES (1) */ ON "C"."ID" = "A"."ID"
> rows: 1

-- Column A.ID cannot be referenced from this part of the query
EXPLAIN
WITH TEST(ID) AS (VALUES 1)
SELECT * FROM TEST A INNER JOIN TEST B LEFT OUTER JOIN TEST C ON C.ID = A.ID ON TRUE;
> exception COLUMN_NOT_FOUND_1

WITH
    A(A) AS (VALUES (1)),
    B(B) AS (VALUES (1)),
    C(C) AS (VALUES (1))
SELECT
    A.A,
    (
        SELECT B.B
        FROM B
        JOIN C
        ON B.B = A.A
        AND C.C = B.B
    )
FROM A;
> A (SELECT B.B FROM B B INNER JOIN C C ON 1=1 WHERE (B.B = A.A) AND (C.C = B.B))
> - -----------------------------------------------------------------------------
> 1 1
> rows: 1

WITH
    A(A) AS (VALUES (1)),
    B(B) AS (VALUES (1)),
    C(C) AS (VALUES (1))
SELECT
    A.A,
    (
        SELECT B.B
        FROM B
        LEFT JOIN C
        ON B.B = A.A
        AND C.C = B.B
    )
FROM A;
> A (SELECT B.B FROM B B LEFT OUTER JOIN C C ON (B.B = A.A) AND (C.C = B.B))
> - ------------------------------------------------------------------------
> 1 1
> rows: 1

-- Duplicate table aliases in the same FROM clause

CREATE TABLE A(ID1 INT PRIMARY KEY);
> ok

CREATE TABLE B(ID2 INT PRIMARY KEY);
> ok

SELECT * FROM A C JOIN B C;
> exception DUPLICATE_TABLE_ALIAS_1

SELECT * FROM A C, B c;
> exception DUPLICATE_TABLE_ALIAS_1

SELECT * FROM A C LEFT JOIN B C ON TRUE;
> exception DUPLICATE_TABLE_ALIAS_1

SELECT * FROM A C CROSS JOIN (A D JOIN B C ON TRUE);
> exception DUPLICATE_TABLE_ALIAS_1

SELECT * FROM A, B A;
> exception DUPLICATE_TABLE_ALIAS_1

SELECT * FROM A, A A;
> exception DUPLICATE_TABLE_ALIAS_1

-- Different aliases, the same alias in different query levels, and the same table name in different schemas

SELECT * FROM A C JOIN A D;
> ID1 ID1
> --- ---
> rows: 0

SELECT * FROM A WHERE EXISTS (SELECT * FROM B A);
> ID1
> ---
> rows: 0

CREATE SCHEMA S1;
> ok

CREATE SCHEMA S2;
> ok

CREATE TABLE S1.T(ID INT);
> ok

CREATE TABLE S2.T(ID INT);
> ok

SELECT COUNT(*) FROM S1.T, S2.T;
>> 0

DROP SCHEMA S1 CASCADE;
> ok

DROP SCHEMA S2 CASCADE;
> ok

DROP TABLE A, B;
> ok

CREATE TABLE A(A INT) AS SELECT X FROM SYSTEM_RANGE(1, 2);
> ok

CREATE TABLE B(B INT) AS SELECT 1;
> ok

-- A correlation name of a parenthesized joined table is an alias of the
-- whole joined result.

SELECT X.* FROM (A INNER JOIN B ON B = A) X;
> A B
> - -
> 1 1
> rows: 1

SELECT X.* FROM (A LEFT OUTER JOIN B ON B = A) X;
> A B
> - ----
> 1 1
> 2 null
> rows: 2

CREATE TABLE C(C INT) AS SELECT X FROM SYSTEM_RANGE(1, 2);
> ok

SELECT X.* FROM (A INNER JOIN (A A2 INNER JOIN C ON C.C = A2.A) ON A.A = A2.A) X;
> A A C
> - - -
> 1 1 1
> 2 2 2
> rows: 2

SELECT * FROM (A INNER JOIN (A A2 INNER JOIN C ON C.C = A2.A) ON A.A = A2.A) X(V1, V2, V3);
> V1 V2 V3
> -- -- --
> 1  1  1
> 2  2  2
> rows: 2

DROP TABLE A, B, C;
> ok

-- Issue #4364: WHERE must not access an array for rows rejected by ON.
CREATE TABLE ITEM(ID INT PRIMARY KEY, TAGS INT ARRAY);
> ok

INSERT INTO ITEM VALUES (1, ARRAY[1, 2, 3]);
> update count: 1

SELECT I.ID, I.TAGS FROM ITEM I
    JOIN SYSTEM_RANGE(1, 1000) T ON COALESCE(CARDINALITY(I.TAGS), 0) >= T.X
    WHERE I.TAGS[T.X] > 5;
> ID TAGS
> -- ----
> rows: 0

SELECT I.ID FROM ITEM I
    JOIN SYSTEM_RANGE(1, 1000) T ON COALESCE(CARDINALITY(I.TAGS), 0) >= T.X
    WHERE I.TAGS[T.X] = 2;
>> 1

SELECT I.ID FROM ITEM I
    JOIN SYSTEM_RANGE(1, 1000) T ON COALESCE(CARDINALITY(I.TAGS), 0) >= T.X
    WHERE I.ID = 1 AND I.TAGS[T.X] > 1 AND I.TAGS[T.X] < 3;
>> 1

SELECT I.ID FROM ITEM I
    JOIN SYSTEM_RANGE(1, 1000) T ON COALESCE(CARDINALITY(I.TAGS), 0) >= T.X
    WHERE I.TAGS[T.X] = 2 OR T.X = 3;
> ID
> --
> 1
> 1
> rows: 2

-- Independent conjuncts can still be used as index bounds.
EXPLAIN SELECT I.ID FROM ITEM I
    JOIN SYSTEM_RANGE(1, 1000) T ON COALESCE(CARDINALITY(I.TAGS), 0) >= T.X
    WHERE I.ID = 1 AND I.TAGS[T.X] = 2;
>> SELECT "I"."ID" FROM "PUBLIC"."ITEM" "I" /* PUBLIC.PRIMARY_KEY_2: ID = 1 */ /* WHERE I.ID = 1 */ INNER JOIN SYSTEM_RANGE(1, 1000) "T" /* range index: X <= COALESCE(CARDINALITY(I.TAGS), 0) */ ON COALESCE(CARDINALITY("I"."TAGS"), 0) >= "T"."X" WHERE ("I"."ID" = 1) AND ("I"."TAGS"["T"."X"] = 2)

SELECT I.ID FROM ITEM I
    JOIN SYSTEM_RANGE(1, 1000) T ON COALESCE(CARDINALITY(I.TAGS), 0) >= T.X
    WHERE I.TAGS[T.X + 1] = 2;
> exception ARRAY_ELEMENT_ERROR_2

CREATE TABLE IDX(X INT PRIMARY KEY) AS SELECT X FROM SYSTEM_RANGE(1, 4);
> ok

-- The same guard can protect a later ON condition.
SELECT I.ID FROM ITEM I
    JOIN SYSTEM_RANGE(1, 1000) T ON COALESCE(CARDINALITY(I.TAGS), 0) >= T.X
    JOIN IDX S ON I.TAGS[T.X] = S.X WHERE S.X = 2;
>> 1

-- A filter on T or a search bound for I must not bypass the join.
SELECT I.ID FROM IDX T JOIN ITEM I ON I.ID = T.X WHERE ARRAY[1, 2][T.X] = 1;
>> 1

SELECT I.ID FROM IDX T JOIN ITEM I ON I.ID = T.X WHERE ARRAY[1, 2][T.X] = I.ID;
>> 1

-- The safety check runs before a VALUES subquery is prepared.
SELECT I.ID FROM ITEM I JOIN IDX T ON T.X IN (VALUES (I.ID));
>> 1

SELECT I.ID FROM ITEM I JOIN IDX T ON I.ID = T.X WHERE (VALUES (T.X)) = 1;
>> 1

SELECT I.ID FROM ITEM I JOIN IDX T ON I.ID = T.X WHERE T.* IS NULL;
> exception SYNTAX_ERROR_1

CREATE TABLE E(K INT PRIMARY KEY, S VARCHAR(8)) AS VALUES (0, 'abc'), (2, '3');
> ok

SELECT I.ID FROM ITEM I JOIN E ON COALESCE(K, 0) <> 0 WHERE 6 / K = 3;
>> 1

SELECT I.ID FROM ITEM I JOIN E ON COALESCE(K, 0) <> 0 WHERE MOD(6, K) = 0;
>> 1

SELECT I.ID FROM ITEM I JOIN E ON COALESCE(K, 0) <> 0 WHERE CAST(S AS INT) = 3;
>> 1

INSERT INTO ITEM VALUES (2, NULL);
> update count: 1

SELECT I.ID FROM ITEM I JOIN SYSTEM_RANGE(1, 4) T ON T.X <= CARDINALITY(I.TAGS)
    WHERE I.TAGS[T.X] = 2;
>> 1

SELECT I.ID FROM ITEM I JOIN SYSTEM_RANGE(1, 4) T ON T.X >= CARDINALITY(I.TAGS)
    WHERE I.TAGS[1] = 1;
> ID
> --
> 1
> 1
> rows: 2

DROP TABLE E, IDX, ITEM;
> ok
