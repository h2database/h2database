-- Copyright 2004-2026 H2 Group. Multiple-Licensed under the MPL 2.0,
-- and the EPL 1.0 (https://h2database.com/html/license.html).
-- Initial Developer: H2 Group
--

SELECT CHAR_LENGTH(CAST(RANDOM_UUID() AS VARCHAR));
>> 36

SELECT RANDOM_UUID() = RANDOM_UUID();
>> FALSE

CREATE LOCAL TEMPORARY TABLE TEST(X BIGINT PRIMARY KEY, R UUID) AS SELECT X, RANDOM_UUID(7) FROM SYSTEM_RANGE(1, 100);
> ok

-- Only the 48-bit millisecond timestamp of a version 7 UUID is guaranteed to be
-- ordered; the order of values generated within the same millisecond depends on
-- the sub-millisecond resolution of the JVM clock, so compare just the timestamp.
VALUES SUBSTRING(RAWTOHEX((SELECT R FROM TEST WHERE X = 1)) FROM 1 FOR 12)
    <= SUBSTRING(RAWTOHEX((SELECT R FROM TEST WHERE X = 100)) FROM 1 FOR 12);
>> TRUE

DROP TABLE TEST;
> ok

SELECT RANDOM_UUID(100);
> exception INVALID_VALUE_2

SELECT NEWID();
> exception FUNCTION_NOT_FOUND_1

SELECT NEWSEQUENTIALID();
> exception FUNCTION_NOT_FOUND_1

SELECT SYS_GUID();
> exception FUNCTION_NOT_FOUND_1

SET MODE MSSQLServer;
> ok

SELECT CHAR_LENGTH(CAST(NEWID() AS VARCHAR));
>> 36

SELECT CHAR_LENGTH(CAST(NEWSEQUENTIALID() AS VARCHAR));
>> 36

SET MODE Oracle;
> ok

SELECT SYS_GUID() IS OF (RAW);
>> TRUE

SELECT OCTET_LENGTH(SYS_GUID());
>> 16

SET MODE PostgreSQL;
> ok

SELECT CHAR_LENGTH(CAST(GEN_RANDOM_UUID() AS VARCHAR));
>> 36

SET MODE Regular;
> ok
