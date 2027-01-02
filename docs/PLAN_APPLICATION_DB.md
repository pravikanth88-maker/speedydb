# Plan: SpeedyDB as the database behind an application

Asked for by the maintainer on 31 December 2026: after the Windows benchmarks, close every gap an ordinary
business application would hit, so that SpeedyDB can one day take PostgreSQL's place. **Status: A1 to A8
built and merged into `v2` on 1 January 2027; the table below is how it was before.**

## Where it stands (tried on a server, 31 December 2026)

| Needed | Today |
|---|---|
| `UPDATE`/`DELETE` in a transaction | refused; `BEGIN` covers INSERTs, over several tables, and queries |
| `PRIMARY KEY`, `UNIQUE` in `CREATE TABLE` | **accepted, not enforced.** `WITH (primary_key = 'id')` refuses rows equal on the time column *and* id, so not a real key on id alone |
| `SELECT .. FOR UPDATE` | **accepted; nothing in the code takes a lock** |
| `DEFAULT` in `CREATE TABLE` | accepted; not checked whether it is used |
| `FOREIGN KEY`, `CHECK` | refused |
| `SERIAL`, sequences | refused |
| `ON CONFLICT`, `RETURNING` | refused |
| `CREATE INDEX`, `JSONB`, functions, triggers | refused |
| Tables without a time column | refused (in-memory temporary tables only) |
| Update of one row | 27 ms on 200,000 rows (laptop busy): the whole part is rewritten |
| Standby server, point-in-time restore | none |

## The main decision: a second kind of table

Column files are right for scans and wrong for changing single rows. So application tables get their own
store: rows in memory by key, versions per row, ordered indexes, the existing kind of log for safety, and
checkpoints to disk. The same SQL engine reads both kinds, also joined in one query. Existing tables stay
as they are.

**First version's limit:** rows and indexes of application tables fit in memory. Later: rows no longer
changed move to SPB.

## Steps

| Step | What | Done when |
|---|---|---|
| A0 | Nothing accepted and ignored: enforce it or refuse it clearly | a test per statement in the table above |
| A1 | Row store with log, checkpoint and recovery; tables without a time column; primary key, `UNIQUE`, `NOT NULL`, `CHECK`, `DEFAULT`, indexes | the kill and fault tests pass on it; one-row update under 2 ms with fsync |
| A2 | Full transactions: insert, update, delete over several tables of both kinds, savepoints, row locks, deadlocks found; read committed and repeatable read, then serializable | random concurrent transactions checked for lost updates and wrong reads; 1,000 kills |
| A3 | Sequences, `SERIAL`, identity columns, `RETURNING`, `ON CONFLICT`, foreign keys, `JSONB` | the same statements give the same answers as PostgreSQL 16 |
| A4 | Real programs: SQLAlchemy, Django, Hibernate, Entity Framework, Npgsql, psycopg, JDBC | their own basic test programs run |
| A5 | Users, passwords and rights per table; audit log; online backup, restore to a point in time | restore tested after a kill during backup |
| A6 | Standby server fed by the log, switched over by hand first | no confirmed row lost when the main server is killed |
| A7 | Functions and triggers: SQL functions first, then the common part of PL/pgSQL | by what real schemas use, counted first |
| A8 | Trust: simulated power cuts (unsynced writes dropped), days of mixed load, TPC-C-like load against PostgreSQL | no error in any; speed reported with misses |

**Way of working (the user, 31 December):** code A0 to A8 first, with short unit tests per step, one
binary kept per step; then precise benchmarks step by step; then fix or optimize; then all suites. Order
A0 to A8, since later steps build on earlier ones.

## Rules

- Analytics must not pay for it: ClickBench, JOB and TPC-H repeats within 3% of the build before.
- Answers are checked against PostgreSQL 16, as analytics are against DuckDB.
- What is not supported gives a clear error, never silence.
- No company system moves to it before A5, A6 and A8 have passed and it has run beside PostgreSQL,
  compared daily, for some weeks.
