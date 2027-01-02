// PostgreSQL's system tables (`pg_catalog`), for clients that browse a server with them: DBeaver,
// JDBC, psql's \d. They are built for each question from the tables there are, in a session of
// their own, so nothing here touches the user's tables or how their queries run. What SpeedyDB
// does not have (operators, partitions ..) is an empty table, not an error.

use super::apptables::{RowsProvider, VIEW};
use crate::rows::{Defer, Index, Meta, Seq, Then};
use super::{Session, SqlEngine, SqlError, SqlOutput, pg_type_mod, pg_type_oid};
use datafusion::arrow::array::{ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, StringArray};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider};
use datafusion::common::{Result as DFResult, ScalarValue};
use datafusion::logical_expr::{ColumnarValue, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility};
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion::sql::sqlparser::ast::{self, Expr, ObjectName, ObjectNamePart, SelectItem, SelectItemQualifiedWildcardKind, SetExpr, Statement, Value, VisitMut, VisitorMut, visit_expressions, visit_relations};
use std::collections::HashMap;
use std::ops::ControlFlow;
use std::sync::Arc;

/// The one database there is.
pub const DATABASE: &str = "speedydb";
pub const VERSION: &str = concat!("PostgreSQL 16.0 (SpeedyDB ", env!("CARGO_PKG_VERSION"), ")");
const OWNER: i64 = 10;
const PUBLIC: i64 = 2200;
const CATALOG: i64 = 11;

/// The tables: columns are whole numbers unless `:t` (text), `:b` (yes or no), `:f` (double),
/// `:a` (array of numbers) or `:s` (array of texts).
const TABLES: &[(&str, &str)] = &[
    // (a function in PostgreSQL, called without arguments)
    ("pg_get_keywords", "word:t catcode:t barelabel:b catdesc:t baredesc:t"),
    ("pg_namespace", "oid nspname:t nspowner nspacl:t"),
    ("pg_database", "oid datname:t datdba encoding datlocprovider:t datistemplate:b datallowconn:b datconnlimit datfrozenxid datminmxid dattablespace datcollate:t datctype:t daticulocale:t datcollversion:t datacl:t"),
    ("pg_class", "oid relname:t relnamespace reltype reloftype relowner relam relfilenode reltablespace relpages reltuples:f relallvisible reltoastrelid relhasindex:b relisshared:b relpersistence:t relkind:t relnatts relchecks relhasrules:b relhastriggers:b relhassubclass:b relrowsecurity:b relforcerowsecurity:b relispopulated:b relreplident:t relispartition:b relrewrite relfrozenxid relminmxid relacl:t reloptions:t relpartbound:t"),
    ("pg_attribute", "attrelid attname:t atttypid attlen attnum attcacheoff atttypmod attndims attbyval:b attalign:t attstorage:t attcompression:t attnotnull:b atthasdef:b atthasmissing:b attidentity:t attgenerated:t attisdropped:b attislocal:b attinhcount attstattarget attcollation attacl:t attoptions:t attfdwoptions:t attmissingval:t"),
    ("pg_type", "oid typname:t typnamespace typowner typlen typbyval:b typtype:t typcategory:t typispreferred:b typisdefined:b typdelim:t typrelid typsubscript:t typelem typarray typinput:t typoutput:t typreceive:t typsend:t typmodin:t typmodout:t typanalyze:t typalign:t typstorage:t typnotnull:b typbasetype typtypmod typndims typcollation typdefaultbin:t typdefault:t typacl:t"),
    ("pg_roles", "oid rolname:t rolsuper:b rolinherit:b rolcreaterole:b rolcreatedb:b rolcanlogin:b rolreplication:b rolconnlimit rolpassword:t rolvaliduntil:t rolbypassrls:b rolconfig:t"),
    ("pg_user", "usename:t usesysid usecreatedb:b usesuper:b userepl:b usebypassrls:b passwd:t valuntil:t useconfig:t"),
    ("pg_am", "oid amname:t amhandler:t amtype:t"),
    ("pg_tablespace", "oid spcname:t spcowner spcacl:t spcoptions:t"),
    ("pg_settings", "name:t setting:t unit:t category:t short_desc:t extra_desc:t context:t vartype:t source:t min_val:t max_val:t enumvals:t boot_val:t reset_val:t sourcefile:t sourceline pending_restart:b"),
    ("pg_tables", "schemaname:t tablename:t tableowner:t tablespace:t hasindexes:b hasrules:b hastriggers:b rowsecurity:b"),
    ("pg_description", "objoid classoid objsubid description:t"),
    ("pg_shdescription", "objoid classoid description:t"),
    ("pg_attrdef", "oid adrelid adnum adbin:t"),
    ("pg_constraint", "oid conname:t connamespace contype:t condeferrable:b condeferred:b convalidated:b conrelid contypid conindid conparentid confrelid confupdtype:t confdeltype:t confmatchtype:t conislocal:b coninhcount connoinherit:b conkey:a confkey:a conpfeqop:t conppeqop:t conffeqop:t confdelsetcols:t conexclop:t conbin:t"),
    ("pg_index", "indexrelid indrelid indnatts indnkeyatts indisunique:b indnullsnotdistinct:b indisprimary:b indisexclusion:b indimmediate:b indisclustered:b indisvalid:b indcheckxmin:b indisready:b indislive:b indisreplident:b indkey:a indcollation:a indclass:a indoption:a indexprs:t indpred:t"),
    ("pg_proc", "oid proname:t pronamespace proowner prolang procost:f prorows:f provariadic prosupport:t prokind:t prosecdef:b proleakproof:b proisstrict:b proretset:b provolatile:t proparallel:t pronargs pronargdefaults prorettype proargtypes:t proallargtypes:t proargmodes:t proargnames:t proargdefaults:t protrftypes:t prosrc:t probin:t prosqlbody:t proconfig:t proacl:t"),
    ("pg_authid", "oid rolname:t rolsuper:b"),
    ("pg_auth_members", "oid roleid member grantor admin_option:b inherit_option:b set_option:b"),
    ("pg_enum", "oid enumtypid enumsortorder:f enumlabel:t"),
    ("pg_collation", "oid collname:t collnamespace collowner collprovider:t collisdeterministic:b collencoding collcollate:t collctype:t colliculocale:t collversion:t"),
    ("pg_conversion", "oid conname:t connamespace conowner conforencoding contoencoding conproc:t condefault:b"),
    ("pg_language", "oid lanname:t lanowner lanispl:b lanpltrusted:b lanplcallfoid laninline lanvalidator lanacl:t"),
    ("pg_extension", "oid extname:t extowner extnamespace extrelocatable:b extversion:t extconfig:t extcondition:t"),
    ("pg_available_extensions", "name:t default_version:t installed_version:t comment:t"),
    ("pg_event_trigger", "oid evtname:t evtevent:t evtowner evtfoid evtenabled:t evttags:t"),
    ("pg_foreign_data_wrapper", "oid fdwname:t fdwowner fdwhandler fdwvalidator fdwacl:t fdwoptions:t"),
    ("pg_foreign_server", "oid srvname:t srvowner srvfdw srvtype:t srvversion:t srvacl:t srvoptions:t"),
    ("pg_foreign_table", "ftrelid ftserver ftoptions:t"),
    ("pg_user_mappings", "umid srvid srvname:t umuser usename:t umoptions:t"),
    ("pg_inherits", "inhrelid inhparent inhseqno inhdetachpending:b"),
    ("pg_partitioned_table", "partrelid partstrat:t partnatts partdefid partattrs:t partclass:t partcollation:t partexprs:t"),
    ("pg_depend", "classid objid objsubid refclassid refobjid refobjsubid deptype:t"),
    ("pg_shdepend", "dbid classid objid objsubid refclassid refobjid deptype:t"),
    ("pg_trigger", "oid tgrelid tgparentid tgname:t tgfoid tgtype tgenabled:t tgisinternal:b tgconstrrelid tgconstrindid tgconstraint tgdeferrable:b tginitdeferred:b tgnargs tgattr:t tgargs:t tgqual:t tgoldtable:t tgnewtable:t"),
    ("pg_rewrite", "oid rulename:t ev_class ev_type:t ev_enabled:t is_instead:b ev_qual:t ev_action:t"),
    ("pg_publication", "oid pubname:t pubowner puballtables:b pubinsert:b pubupdate:b pubdelete:b pubtruncate:b pubviaroot:b"),
    ("pg_publication_rel", "oid prpubid prrelid prqual:t prattrs:t"),
    ("pg_publication_namespace", "oid pnpubid pnnspid"),
    ("pg_publication_tables", "pubname:t schemaname:t tablename:t attnames:t rowfilter:t"),
    ("pg_subscription", "oid subdbid subname:t subowner subenabled:b subbinary:b substream:t subconninfo:t subslotname:t subsynccommit:t subpublications:t"),
    ("pg_aggregate", "aggfnoid aggkind:t aggnumdirectargs aggtransfn:t aggfinalfn:t aggsortop aggtranstype agginitval:t"),
    ("pg_operator", "oid oprname:t oprnamespace oprowner oprkind:t oprcanmerge:b oprcanhash:b oprleft oprright oprresult oprcom oprnegate oprcode:t oprrest:t oprjoin:t"),
    ("pg_opclass", "oid opcmethod opcname:t opcnamespace opcowner opcfamily opcintype opcdefault:b opckeytype"),
    ("pg_opfamily", "oid opfmethod opfname:t opfnamespace opfowner"),
    ("pg_cast", "oid castsource casttarget castfunc castcontext:t castmethod:t"),
    ("pg_range", "rngtypid rngsubtype rngmultitypid rngcollation rngsubopc rngcanonical:t rngsubdiff:t"),
    ("pg_sequence", "seqrelid seqtypid seqstart seqincrement seqmax seqmin seqcache seqcycle:b"),
    ("pg_policy", "oid polname:t polrelid polcmd:t polpermissive:b polroles:t polqual:t polwithcheck:t"),
    ("pg_policies", "schemaname:t tablename:t policyname:t permissive:t roles:t cmd:t qual:t with_check:t"),
    ("pg_db_role_setting", "setdatabase setrole setconfig:t"),
    ("pg_default_acl", "oid defaclrole defaclnamespace defaclobjtype:t defaclacl:t"),
    ("pg_views", "schemaname:t viewname:t viewowner:t definition:t"),
    ("pg_matviews", "schemaname:t matviewname:t matviewowner:t tablespace:t hasindexes:b ispopulated:b definition:t"),
    ("pg_indexes", "schemaname:t tablename:t indexname:t tablespace:t indexdef:t"),
    ("pg_sequences", "schemaname:t sequencename:t sequenceowner:t data_type:t start_value min_value max_value increment_by cycle:b cache_size last_value"),
    ("pg_stat_activity", "datid datname:t pid usesysid usename:t application_name:t client_addr:t client_port backend_start:t query_start:t state:t wait_event:t query:t backend_type:t"),
    ("pg_locks", "locktype:t database relation pid mode:t granted:b"),
    ("pg_stat_user_tables", "relid schemaname:t relname:t seq_scan n_live_tup n_dead_tup"),
    ("pg_stat_replication", "pid usesysid usename:t application_name:t client_addr:t state:t sync_state:t sent_lsn:t write_lsn:t flush_lsn:t replay_lsn:t lag_lsn"),
];

/// The standard's own description of tables, `information_schema`.
const INFO: &[(&str, &str)] = &[
    ("schemata", "catalog_name:t schema_name:t schema_owner:t"),
    ("tables", "table_catalog:t table_schema:t table_name:t table_type:t is_insertable_into:t"),
    ("views", "table_catalog:t table_schema:t table_name:t view_definition:t check_option:t is_updatable:t"),
    ("columns", "table_catalog:t table_schema:t table_name:t column_name:t ordinal_position column_default:t is_nullable:t data_type:t character_maximum_length character_octet_length numeric_precision numeric_precision_radix numeric_scale datetime_precision interval_type:t collation_name:t domain_name:t udt_catalog:t udt_schema:t udt_name:t is_identity:t identity_generation:t identity_start:t identity_increment:t identity_maximum:t identity_minimum:t identity_cycle:t is_generated:t generation_expression:t is_updatable:t"),
    ("table_constraints", "constraint_catalog:t constraint_schema:t constraint_name:t table_catalog:t table_schema:t table_name:t constraint_type:t is_deferrable:t initially_deferred:t enforced:t"),
    ("key_column_usage", "constraint_catalog:t constraint_schema:t constraint_name:t table_catalog:t table_schema:t table_name:t column_name:t ordinal_position position_in_unique_constraint"),
    ("constraint_column_usage", "table_catalog:t table_schema:t table_name:t column_name:t constraint_catalog:t constraint_schema:t constraint_name:t"),
    ("referential_constraints", "constraint_catalog:t constraint_schema:t constraint_name:t unique_constraint_catalog:t unique_constraint_schema:t unique_constraint_name:t match_option:t update_rule:t delete_rule:t"),
    ("check_constraints", "constraint_catalog:t constraint_schema:t constraint_name:t check_clause:t"),
    ("sequences", "sequence_catalog:t sequence_schema:t sequence_name:t data_type:t numeric_precision start_value:t minimum_value:t maximum_value:t increment:t cycle_option:t"),
    ("routines", "routine_catalog:t routine_schema:t routine_name:t routine_type:t data_type:t routine_definition:t external_language:t"),
    ("triggers", "trigger_catalog:t trigger_schema:t trigger_name:t event_manipulation:t event_object_schema:t event_object_table:t action_statement:t action_orientation:t action_timing:t"),
];

/// Types by their PostgreSQL number: name, bytes (-1: varies), category, name in SQL, its array.
const TYPES: &[(i64, &str, i64, &str, &str, i64)] = &[
    (16, "bool", 1, "B", "boolean", 1000),
    (17, "bytea", -1, "U", "bytea", 1001),
    (18, "char", 1, "Z", "\"char\"", 1002),
    (19, "name", 64, "S", "name", 1003),
    (20, "int8", 8, "N", "bigint", 1016),
    (21, "int2", 2, "N", "smallint", 1005),
    (23, "int4", 4, "N", "integer", 1007),
    (25, "text", -1, "S", "text", 1009),
    (26, "oid", 4, "N", "oid", 1028),
    (114, "json", -1, "U", "json", 199),
    (700, "float4", 4, "N", "real", 1021),
    (701, "float8", 8, "N", "double precision", 1022),
    (1042, "bpchar", -1, "S", "character", 1014),
    (1043, "varchar", -1, "S", "character varying", 1015),
    (1082, "date", 4, "D", "date", 1182),
    (1083, "time", 8, "D", "time without time zone", 1183),
    (1114, "timestamp", 8, "D", "timestamp without time zone", 1115),
    (1184, "timestamptz", 8, "D", "timestamp with time zone", 1185),
    (1186, "interval", 16, "T", "interval", 1187),
    (1700, "numeric", -1, "N", "numeric", 1231),
    (2950, "uuid", 16, "U", "uuid", 2951),
    (3802, "jsonb", -1, "U", "jsonb", 3807),
    (22, "int2vector", -1, "A", "int2vector", 1006),
];

/// A client's setting, for SHOW and `pg_settings`.
pub const SETTINGS: &[(&str, &str)] = &[
    ("server_version", "16.0"),
    ("server_version_num", "160000"),
    ("server_encoding", "UTF8"),
    ("client_encoding", "UTF8"),
    ("DateStyle", "ISO, MDY"),
    ("IntervalStyle", "postgres"),
    ("TimeZone", "UTC"),
    ("integer_datetimes", "on"),
    ("standard_conforming_strings", "on"),
    ("search_path", "public"),
    ("transaction_isolation", "read committed"),
    ("default_transaction_isolation", "read committed"),
    ("max_identifier_length", "63"),
    ("max_index_keys", "32"),
    ("lower_case_table_names", "0"),
];

struct Rel {
    /// An application table's rules.
    meta: Option<Arc<Meta>>,
    oid: i64,
    space: i64,
    name: String,
    /// `r`: a table, `v`: a view, `i`: an index, `S`: a sequence
    kind: &'static str,
    schema: SchemaRef,
    rows: Option<usize>,
    bytes: i64,
}

/// A rule of an application table.
struct Con {
    oid: i64,
    name: String,
    /// `p`, `u`, `f` or `c`
    kind: &'static str,
    rel: i64,
    index: i64,
    columns: Vec<i64>,
    to: Option<(i64, Vec<i64>, Then, Then)>,
    text: String,
    defer: Defer,
}

struct Ix {
    oid: i64,
    rel: i64,
    ix: Index,
    text: String,
}

/// What the functions look up.
struct Known {
    cons: Vec<Con>,
    indexes: Vec<Ix>,
    seqs: Vec<(i64, Seq)>,
    rels: Vec<Rel>,
    spaces: Vec<(i64, String)>,
    user: String,
    acl: Option<Arc<crate::rows::auth::Acl>>,
    repl: Option<(String, u64, u64, bool)>,
}

impl Known {
    /// The owner of a table. One without an owner belongs to whoever runs the server.
    fn owner(&self, table: &str) -> &str {
        self.acl.as_ref().and_then(|a| a.owners.get(table)).map_or(self.user.as_str(), |o| o)
    }

    /// Comments: the table's number, the column's (0: of the table itself) and the text.
    fn comments(&self) -> impl Iterator<Item = (i64, i64, &str)> {
        self.rels.iter().filter_map(|r| Some((r.oid, r.meta.as_ref()?))).flat_map(|(o, m)| {
            let columns = m.columns.iter().enumerate().filter_map(move |(i, c)| Some((o, i as i64 + 1, c.comment.as_deref()?)));
            m.comment.as_deref().map(|c| (o, 0, c)).into_iter().chain(columns)
        })
    }

    fn role(&self, name: &str) -> i64 {
        if name == self.user { OWNER } else { oid_of(&format!("role.{name}")) }
    }

    fn others(&self) -> impl Iterator<Item = &crate::rows::auth::User> {
        self.acl.iter().flat_map(|a| a.users.values()).filter(|u| u.name != self.user)
    }
}

/// A number that stays the same for a name, over restarts too (FNV-1a).
fn oid_of(name: &str) -> i64 {
    let h = name.bytes().fold(0xcbf29ce484222325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100000001b3));
    16384 + ((h ^ h >> 32) % 2_000_000_000) as i64
}

fn columns(spec: &str) -> SchemaRef {
    let one = |c: &str| match c.split_once(':') {
        None => Field::new(c, DataType::Int64, true),
        Some((n, "t")) => Field::new(n, DataType::Utf8, true),
        Some((n, "b")) => Field::new(n, DataType::Boolean, true),
        Some((n, "a")) => {
            let f = Field::new(n, DataType::new_list(DataType::Int64, true), true);
            // (some are vectors, written without braces)
            if n.starts_with("ind") { super::pgforms::marked(f, "22") } else { f }
        }
        Some((n, "s")) => Field::new(n, DataType::new_list(DataType::Utf8, true), true),
        Some((n, _)) => Field::new(n, DataType::Float64, true),
    };
    Arc::new(Schema::new(spec.split(' ').map(one).collect::<Vec<_>>()))
}

/// Rows as (column, value); columns not named are NULL.
type Row = Vec<(&'static str, ScalarValue)>;

fn batch(schema: &SchemaRef, rows: &[Row]) -> DFResult<RecordBatch> {
    let cols = schema.fields().iter().map(|f| -> DFResult<ArrayRef> {
        let vals = rows.iter().map(|r| r.iter().find(|(n, _)| n == f.name()).map(|(_, v)| v));
        let a: ArrayRef = match f.data_type() {
            DataType::Int64 => Arc::new(vals.map(|v| if let Some(ScalarValue::Int64(x)) = v { *x } else { None }).collect::<Int64Array>()),
            DataType::Boolean => Arc::new(vals.map(|v| if let Some(ScalarValue::Boolean(x)) = v { *x } else { None }).collect::<BooleanArray>()),
            DataType::Float64 => Arc::new(vals.map(|v| if let Some(ScalarValue::Float64(x)) = v { *x } else { None }).collect::<Float64Array>()),
            t @ DataType::List(_) => {
                let none = ScalarValue::try_from(t)?;
                match rows.len() {
                    0 => datafusion::arrow::array::new_empty_array(t),
                    _ => ScalarValue::iter_to_array(vals.map(|v| v.cloned().unwrap_or(none.clone())))?,
                }
            }
            _ => Arc::new(vals.map(|v| if let Some(ScalarValue::Utf8(x)) = v { x.as_deref() } else { None }).collect::<StringArray>()),
        };
        debug_assert_eq!(a.data_type(), f.data_type());
        Ok(a)
    });
    Ok(RecordBatch::try_new(schema.clone(), cols.collect::<DFResult<Vec<_>>>()?)?)
}

fn list(v: &[i64]) -> ScalarValue {
    ScalarValue::List(ScalarValue::new_list_nullable(&v.iter().map(|x| ScalarValue::from(*x)).collect::<Vec<_>>(), &DataType::Int64))
}

/// The type of an array type's values, and its name.
pub fn element_of(oid: i32) -> Option<(i32, &'static str)> {
    TYPES.iter().find(|t| t.5 == oid as i64 && oid != 0).map(|t| (t.0 as i32, t.4))
}

/// The array type of a type.
pub fn array_of(oid: i32) -> i32 {
    TYPES.iter().find(|t| t.0 == oid as i64).map_or(1009, |t| t.5 as i32)
}

/// A column's type as PostgreSQL numbers it, and its length or digits.
fn type_of(r: &Rel, i: usize) -> (i64, i64) {
    let f = r.schema.field(i);
    if let Some(m) = r.meta.as_ref().map(|m| &m.columns[i]).filter(|c| c.most > 0) {
        return (if m.ty.item().is_some() { 1015 } else { 1043 }, m.most as i64 + 4);
    }
    let own = f.metadata().get(super::pgforms::MARK).and_then(|m| m.parse().ok());
    if let (None, datafusion::arrow::datatypes::DataType::List(e) | datafusion::arrow::datatypes::DataType::LargeList(e)) = (own, f.data_type()) {
        return (array_of(pg_type_oid(e.data_type())) as i64, pg_type_mod(e.data_type()) as i64);
    }
    (own.unwrap_or(pg_type_oid(f.data_type()) as i64), pg_type_mod(f.data_type()) as i64)
}

/// A column's DEFAULT as PostgreSQL shows it; clients look for the `::regclass`.
fn default_of(r: &Rel, i: usize) -> Option<String> {
    let c = r.meta.as_ref().map(|m| &m.columns[i]).filter(|c| !is_identity(c))?;
    let d = c.default.clone()?;
    Some(match d.strip_prefix("nextval('").and_then(|x| x.strip_suffix("')")) {
        Some(n) => format!("nextval('{}'::regclass)", quote_ident(&n.trim_matches('"').replace("\"\"", "\""))),
        None => d,
    })
}

fn is_identity(c: &crate::rows::Column) -> bool {
    c.always
}

fn rule(t: Then) -> (&'static str, &'static str) {
    match t {
        Then::Refuse => ("a", "NO ACTION"),
        Then::Follow => ("c", "CASCADE"),
        Then::Null => ("n", "SET NULL"),
        Then::Default => ("d", "SET DEFAULT"),
    }
}

macro_rules! row {
    ($($n:ident: $v:expr),* $(,)?) => { vec![$((stringify!($n), ScalarValue::from($v))),*] };
}

fn dir_bytes(d: &std::path::Path) -> i64 {
    let Ok(rd) = std::fs::read_dir(d) else { return 0 };
    rd.flatten().filter_map(|e| e.metadata().ok()).filter(|m| m.is_file()).map(|m| m.len() as i64).sum()
}

/// The relations a statement names, and the functions.
fn names(st: &Statement) -> (Vec<ObjectName>, Vec<String>) {
    let (mut rels, mut funs) = (Vec::new(), Vec::new());
    let _ = visit_relations(st, |r| {
        rels.push(r.clone());
        ControlFlow::<()>::Continue(())
    });
    let _ = visit_expressions(st, |e| {
        if let Expr::Function(f) = e {
            funs.push(part(&f.name, 0).to_lowercase());
        }
        ControlFlow::<()>::Continue(())
    });
    (rels, funs)
}

/// The `i`th part of a name from its end.
fn part(n: &ObjectName, i: usize) -> String {
    let id = n.0.len().checked_sub(i + 1).and_then(|k| n.0[k].as_ident());
    id.map_or(String::new(), |x| if x.quote_style.is_some() { x.value.clone() } else { x.value.to_lowercase() })
}

fn is_ours(n: &ObjectName) -> bool {
    ["pg_catalog", "information_schema"].contains(&part(n, 1).as_str()) || n.0.len() == 1 && TABLES.iter().any(|t| t.0 == part(n, 0))
}

/// Whether this is a question about the system: it reads `pg_catalog`, or reads no table and
/// calls one of PostgreSQL's own functions.
pub fn answers(st: &Statement) -> bool {
    if !matches!(st, Statement::Query(_)) {
        return false;
    }
    let (rels, funs) = names(st);
    if !rels.is_empty() {
        return rels.iter().any(is_ours);
    }
    funs.iter().any(|f| f.starts_with("pg_") || f.starts_with("has_") || FUNCTIONS.contains(&f.as_str()))
}

const FUNCTIONS: &[&str] = &["version", "current_database", "current_catalog", "current_schema", "current_schemas", "session_user", "current_user", "user", "current_setting", "format_type", "quote_ident", "to_regtype", "to_regclass", "obj_description", "shobj_description", "col_description", "txid_current"];

/// The values of an array written as text, `'{a,b}'`; `None` where one is quoted or missing.
fn plain_array(e: &Expr) -> Option<Vec<Expr>> {
    match e {
        Expr::Nested(e) => plain_array(e),
        Expr::Cast { expr, .. } => plain_array(expr),
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) => {
                let s = s.trim().strip_prefix('{')?.strip_suffix('}')?;
                if s.is_empty() || s.contains(['"', '\\', '{']) || s.split(',').any(|x| x.trim().is_empty() || x.trim().eq_ignore_ascii_case("null")) {
                    return None;
                }
                Some(s.split(',').map(|x| Expr::Value(Value::SingleQuotedString(x.trim().to_string()).into())).collect())
            }
            _ => None,
        },
        _ => None,
    }
}

/// PostgreSQL's ways of writing that DataFusion does not take.
struct Plain<'a>(&'a Known);

impl VisitorMut for Plain<'_> {
    type Break = ();

    /// `FROM pg_get_keywords()`: here a table.
    fn pre_visit_table_factor(&mut self, t: &mut ast::TableFactor) -> ControlFlow<()> {
        if let ast::TableFactor::Table { name, args, .. } = t {
            if args.as_ref().is_some_and(|a| a.args.is_empty()) && is_ours(name) {
                *args = None;
            } else if args.is_some() && name.0.len() > 1 && part(name, 1) == "pg_catalog" {
                name.0.remove(0);
            }
        }
        ControlFlow::Continue(())
    }

    fn pre_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        let word = |t: &ast::DataType| t.to_string().to_lowercase().trim_start_matches("pg_catalog.").to_string();
        match e {
            // `x::regclass::text`: the name
            Expr::Cast { expr, data_type, .. } if ["text", "varchar", "name"].contains(&word(data_type).as_str()) => {
                if let Expr::Cast { expr: x, data_type: t, .. } = expr.as_ref()
                    && word(t) == "regclass"
                    && !matches!(x.as_ref(), Expr::Value(_))
                {
                    *e = super::pgforms::call("pg_relname", vec![x.as_ref().clone()]);
                } else if let Expr::Cast { expr: x, data_type: t, .. } = expr.as_ref()
                    && word(t) == "regtype"
                    && !matches!(x.as_ref(), Expr::Value(_))
                {
                    *e = super::pgforms::call("format_type", vec![x.as_ref().clone(), Expr::Value(Value::Null.into())]);
                }
            }
            Expr::CompoundFieldAccess { root, access_chain } => {
                // these vectors count from 0
                if let ([ast::AccessExpr::Subscript(ast::Subscript::Index { index })], Expr::Identifier(n)) = (access_chain.as_mut_slice(), root.as_ref())
                    && ["indkey", "indoption", "indclass", "indcollation"].contains(&n.value.to_lowercase().as_str())
                {
                    *index = Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(index.clone()))), op: ast::BinaryOperator::Plus, right: Box::new(Expr::Value(Value::Number("1".into(), false).into())) };
                } else if let [ast::AccessExpr::Dot(Expr::Identifier(f))] = access_chain.as_slice() {
                    *e = super::pgforms::call("get_field", vec![root.as_ref().clone(), Expr::Value(Value::SingleQuotedString(f.value.to_lowercase()).into())]);
                } else if let [first @ .., ast::AccessExpr::Subscript(ast::Subscript::Index { index })] = access_chain.as_mut_slice()
                    && let Some(ast::AccessExpr::Dot(Expr::Identifier(n))) = first.last()
                    && ["indkey", "indoption", "indclass", "indcollation"].contains(&n.value.to_lowercase().as_str())
                {
                    *index = Expr::BinaryOp { left: Box::new(Expr::Nested(Box::new(index.clone()))), op: ast::BinaryOperator::Plus, right: Box::new(Expr::Value(Value::Number("1".into(), false).into())) };
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        // `x <> ALL ('{a,b}')` and `x = ANY ('{a,b}')`: a list
        let list = match e {
            Expr::AllOp { left, compare_op: ast::BinaryOperator::NotEq, right } => plain_array(right).map(|l| (left.clone(), l, true)),
            Expr::AnyOp { left, compare_op: ast::BinaryOperator::Eq, right, .. } => plain_array(right).map(|l| (left.clone(), l, false)),
            _ => None,
        };
        if let Some((expr, list, negated)) = list {
            *e = Expr::InList { expr, list, negated };
            return ControlFlow::Continue(());
        }
        if let Expr::BinaryOp { left, op: op @ ast::BinaryOperator::PGCustomBinaryOperator(_), right } = e {
            use ast::BinaryOperator as B;
            // `a OPERATOR(pg_catalog.~~) b`, as drivers write to be sure whose operator it is
            let B::PGCustomBinaryOperator(names) = &*op else { unreachable!() };
            let known = match names.last().map_or("", |s| s.as_str()) {
                "=" => B::Eq,
                "<>" | "!=" => B::NotEq,
                "<" => B::Lt,
                "<=" => B::LtEq,
                ">" => B::Gt,
                ">=" => B::GtEq,
                "+" => B::Plus,
                "-" => B::Minus,
                "||" => B::StringConcat,
                "~" => B::PGRegexMatch,
                "!~" => B::PGRegexNotMatch,
                w @ ("~~" | "!~~" | "~~*" | "!~~*") => {
                    let (negated, any) = (w.starts_with('!'), w.ends_with('*'));
                    let (expr, pattern) = (left.clone(), right.clone());
                    *e = if any { Expr::ILike { negated, any: false, expr, pattern, escape_char: None } } else { Expr::Like { negated, any: false, expr, pattern, escape_char: None } };
                    return ControlFlow::Continue(());
                }
                _ => return ControlFlow::Continue(()),
            };
            *op = known;
            return ControlFlow::Continue(());
        }
        match e {
            Expr::Function(f) if f.name.0.len() > 1 && ["pg_catalog", "information_schema"].contains(&part(&f.name, f.name.0.len() - 1).as_str()) => {
                f.name.0.remove(0);
                if part(&f.name, 0) == "_pg_expandarray" {
                    let x = e.clone();
                    *e = super::pgforms::call("unnest", vec![x]);
                }
            }
            Expr::Cast { expr, data_type, .. } => {
                let to = data_type.to_string().to_lowercase();
                let to = to.trim_start_matches("pg_catalog.").trim_matches('"');
                let text = match expr.as_ref() {
                    Expr::Value(v) => match &v.value {
                        Value::SingleQuotedString(s) => Some(s.trim_start_matches("pg_catalog.").trim_start_matches("public.").trim_matches('"').to_string()),
                        _ => None,
                    },
                    _ => None,
                };
                let found = |n: Option<i64>| Expr::Value(n.map_or(Value::Null, |n| Value::Number(n.to_string(), false)).into());
                match (to, text) {
                    ("regclass", Some(t)) => *e = found(t.parse().ok().or_else(|| self.0.rels.iter().find(|r| r.name == t).map(|r| r.oid))),
                    ("regnamespace", Some(t)) => *e = found(t.parse().ok().or_else(|| self.0.spaces.iter().find(|r| r.1 == t).map(|r| r.0))),
                    ("regtype", Some(t)) => *e = found(TYPES.iter().find(|r| r.1 == t || r.4 == t).map(|r| r.0)),
                    // (the name a function found)
                    ("regclass", None) if matches!(expr.as_ref(), Expr::Function(_)) => *e = super::pgforms::call("to_regclass", vec![expr.as_ref().clone()]),
                    ("regclass" | "regnamespace" | "regtype" | "regproc" | "regprocedure" | "regrole" | "regoper", _) => {
                        let x = std::mem::replace(expr.as_mut(), Expr::Value(Value::Null.into()));
                        *e = x;
                    }
                    ("oid" | "xid" | "int2vector" | "oidvector", _) => *data_type = ast::DataType::BigInt(None),
                    ("name" | "char" | "bpchar", _) => *data_type = ast::DataType::Text,
                    _ => {}
                }
            }
            _ => {}
        }
        ControlFlow::Continue(())
    }

    /// `SELECT c.oid, c.*`: here `c.*` has the oid, and DataFusion takes a name only once.
    fn pre_visit_query(&mut self, q: &mut ast::Query) -> ControlFlow<()> {
        fn each(b: &mut SetExpr) {
            match b {
                SetExpr::Select(s) => {
                    let stars: Vec<String> = s
                        .projection
                        .iter()
                        .filter_map(|p| match p {
                            SelectItem::QualifiedWildcard(SelectItemQualifiedWildcardKind::ObjectName(n), _) => Some(part(n, 0)),
                            _ => None,
                        })
                        .collect();
                    let twice = |p: &SelectItem| matches!(p, SelectItem::UnnamedExpr(Expr::CompoundIdentifier(i)) if i.len() == 2 && i[1].value.eq_ignore_ascii_case("oid") && stars.contains(&i[0].value.to_lowercase()));
                    s.projection.retain(|p| !twice(p));
                    // `SELECT oid, 'c', oid`: the second one under a name of its own
                    let mut seen = Vec::new();
                    for (i, p) in s.projection.iter_mut().enumerate() {
                        if let SelectItem::UnnamedExpr(e) = p {
                            if seen.contains(e) {
                                *p = SelectItem::ExprWithAlias { expr: e.clone(), alias: ast::Ident::new(format!("column{}", i + 1)) };
                            } else {
                                seen.push(e.clone());
                            }
                        }
                    }
                }
                SetExpr::SetOperation { left, right, .. } => {
                    each(left);
                    each(right);
                }
                _ => {}
            }
        }
        each(&mut q.body);
        ControlFlow::Continue(())
    }
}

/// One of PostgreSQL's functions, worked out value by value.
struct Fun {
    name: String,
    gives: DataType,
    signature: Signature,
    run: Arc<dyn Fn(&[ScalarValue]) -> ScalarValue + Send + Sync>,
}

impl std::fmt::Debug for Fun {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name)
    }
}
impl PartialEq for Fun {
    fn eq(&self, o: &Self) -> bool {
        self.name == o.name
    }
}
impl Eq for Fun {}
impl std::hash::Hash for Fun {
    fn hash<H: std::hash::Hasher>(&self, h: &mut H) {
        self.name.hash(h)
    }
}

impl ScalarUDFImpl for Fun {
    fn name(&self) -> &str {
        &self.name
    }
    fn signature(&self) -> &Signature {
        &self.signature
    }
    fn return_type(&self, _: &[DataType]) -> DFResult<DataType> {
        Ok(self.gives.clone())
    }
    fn invoke_with_args(&self, a: ScalarFunctionArgs) -> DFResult<ColumnarValue> {
        let constant = a.args.iter().all(|x| matches!(x, ColumnarValue::Scalar(_)));
        let n = if constant { 1 } else { a.number_rows };
        let mut out = Vec::with_capacity(n);
        for i in 0..n {
            let args = a.args.iter().map(|x| match x {
                ColumnarValue::Scalar(s) => Ok(s.clone()),
                ColumnarValue::Array(v) => ScalarValue::try_from_array(v, i),
            });
            let v = (self.run)(&args.collect::<DFResult<Vec<_>>>()?);
            out.push(if v.is_null() { ScalarValue::try_from(&self.gives)? } else { v });
        }
        if constant {
            return Ok(ColumnarValue::Scalar(out.remove(0)));
        }
        if out.is_empty() {
            return Ok(ColumnarValue::Array(datafusion::arrow::array::new_empty_array(&self.gives)));
        }
        Ok(ColumnarValue::Array(ScalarValue::iter_to_array(out)?))
    }
}

fn int(a: &[ScalarValue], i: usize) -> Option<i64> {
    match a.get(i)?.cast_to(&DataType::Int64).ok()? {
        ScalarValue::Int64(v) => v,
        _ => None,
    }
}

fn text(a: &[ScalarValue], i: usize) -> Option<String> {
    match a.get(i)?.cast_to(&DataType::Utf8).ok()? {
        ScalarValue::Utf8(v) => v,
        _ => None,
    }
}

/// The type `oid` as SQL writes it, e.g. `numeric(18,2)`.
fn type_name(oid: i64, modifier: Option<i64>) -> String {
    if let Some(t) = TYPES.iter().find(|t| t.5 == oid) {
        return format!("{}[]", type_name(t.0, modifier));
    }
    match (TYPES.iter().find(|t| t.0 == oid), modifier.filter(|m| *m >= 4)) {
        (Some(t), Some(m)) if oid == 1700 => format!("{}({},{})", t.4, (m - 4) >> 16, (m - 4) & 0xffff),
        (Some(t), Some(m)) if oid == 1043 || oid == 1042 => format!("{}({})", t.4, m - 4),
        (Some(t), _) => t.4.to_string(),
        (None, _) => "???".into(),
    }
}

pub(super) fn quote_ident(s: &str) -> String {
    let plain = s.starts_with(|c: char| c.is_ascii_lowercase() || c == '_') && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if plain { s.to_string() } else { format!("\"{}\"", s.replace('"', "\"\"")) }
}

fn functions(ctx: &SessionContext, k: &Arc<Known>) {
    let add = |name: &str, gives: DataType, run: Arc<dyn Fn(&[ScalarValue]) -> ScalarValue + Send + Sync>| {
        let signature = Signature::one_of(vec![datafusion::logical_expr::TypeSignature::Nullary, datafusion::logical_expr::TypeSignature::VariadicAny], Volatility::Stable);
        ctx.register_udf(ScalarUDF::new_from_impl(Fun { name: name.into(), gives, signature, run }));
    };
    let string = |s: &str| {
        let s = s.to_string();
        Arc::new(move |_: &[ScalarValue]| ScalarValue::from(s.as_str())) as Arc<dyn Fn(&[ScalarValue]) -> ScalarValue + Send + Sync>
    };
    add("version", DataType::Utf8, string(VERSION));
    add("current_database", DataType::Utf8, string(DATABASE));
    add("current_catalog", DataType::Utf8, string(DATABASE));
    add("current_schema", DataType::Utf8, string("public"));
    for n in ["session_user", "current_user", "user"] {
        add(n, DataType::Utf8, string(&k.user));
    }
    {
        let k = k.clone();
        add("pg_get_userbyid", DataType::Utf8, Arc::new(move |a| {
            let other = int(a, 0).and_then(|o| k.others().find(|u| k.role(&u.name) == o));
            ScalarValue::from(other.map_or(k.user.as_str(), |u| u.name.as_str()))
        }));
    }
    add("pg_encoding_to_char", DataType::Utf8, string("UTF8"));
    add("pg_get_expr", DataType::Utf8, Arc::new(|a| ScalarValue::Utf8(text(a, 0))));
    let known = k.clone();
    add("pg_get_constraintdef", DataType::Utf8, Arc::new(move |a| ScalarValue::Utf8(known.cons.iter().find(|c| int(a, 0) == Some(c.oid)).map(|c| c.text.clone()))));
    let known = k.clone();
    add("pg_get_indexdef", DataType::Utf8, Arc::new(move |a| {
        let x = known.indexes.iter().find(|c| int(a, 0) == Some(c.oid));
        ScalarValue::Utf8(x.and_then(|x| match int(a, 1) {
            None | Some(0) => Some(x.text.clone()),
            Some(n) => {
                let r = known.rels.iter().find(|r| r.oid == x.rel)?;
                Some(quote_ident(r.schema.field(*x.ix.columns.get(n as usize - 1)?).name()))
            }
        }))
    }));
    let known = k.clone();
    add("pg_relname", DataType::Utf8, Arc::new(move |a| ScalarValue::Utf8(int(a, 0).map(|o| known.rels.iter().find(|r| r.oid == o).map_or(o.to_string(), |r| quote_ident(&r.name))))));
    let known = k.clone();
    add("pg_get_serial_sequence", DataType::Utf8, Arc::new(move |a| {
        let (t, c) = (text(a, 0).unwrap_or_default(), text(a, 1).unwrap_or_default());
        let t = t.trim_start_matches("public.").trim_matches('"').to_string();
        let r = known.rels.iter().find(|r| r.name == t && r.meta.is_some());
        let d = r.and_then(|r| r.meta.as_ref()?.columns.iter().find(|x| x.name == c)?.default.clone());
        ScalarValue::Utf8(d.and_then(|d| Some(format!("public.{}", quote_ident(d.strip_prefix("nextval('")?.strip_suffix("')")?.trim_matches('"'))))))
    }));
    // an array's values with their places, as rows
    let pair = datafusion::arrow::datatypes::Fields::from(vec![Field::new("x", DataType::Int64, true), Field::new("n", DataType::Int64, true)]);
    let one = Arc::new(Field::new_list_field(DataType::Struct(pair.clone()), true));
    add("_pg_expandarray", DataType::List(one.clone()), Arc::new(move |a| {
        use datafusion::arrow::array::{AsArray, ListArray, StructArray};
        let Some(ScalarValue::List(l)) = a.first() else { return ScalarValue::Null };
        let v = l.value(0);
        let v = v.as_primitive::<datafusion::arrow::datatypes::Int64Type>().clone();
        let n = v.len();
        let s = StructArray::new(pair.clone(), vec![Arc::new(v), Arc::new(Int64Array::from_iter_values(1..=n as i64))], None);
        ScalarValue::List(Arc::new(ListArray::new(one.clone(), datafusion::arrow::buffer::OffsetBuffer::from_lengths([n]), Arc::new(s), None)))
    }));
    let known = k.clone();
    add("pg_key_names", DataType::List(Arc::new(Field::new_list_field(DataType::Utf8, true))), Arc::new(move |a| {
        use datafusion::arrow::array::AsArray;
        let (Some(rel), Some(ScalarValue::List(l))) = (int(a, 0), a.get(1)) else { return ScalarValue::Null };
        let v = l.value(0);
        let names: Vec<ScalarValue> = v.as_primitive::<datafusion::arrow::datatypes::Int64Type>().values().iter().map(|n| ScalarValue::from(known.column(rel, *n))).collect();
        ScalarValue::List(ScalarValue::new_list_nullable(&names, &DataType::Utf8))
    }));
    for n in ["obj_description", "col_description"] {
        let k = k.clone();
        add(n, DataType::Utf8, Arc::new(move |a| {
            let column = if n == "col_description" { int(a, 1).unwrap_or(-1) } else { 0 };
            ScalarValue::Utf8(k.comments().find(|c| int(a, 0) == Some(c.0) && c.1 == column).map(|c| c.2.to_string()))
        }));
    }
    // there are no advisory locks to give back
    for n in ["pg_advisory_unlock_all", "pg_get_partkeydef", "pg_get_viewdef", "pg_get_functiondef", "pg_get_triggerdef", "pg_get_ruledef", "shobj_description", "pg_tablespace_location"] {
        add(n, DataType::Utf8, Arc::new(|_| ScalarValue::Utf8(None)));
    }
    let fields = Arc::new(Field::new_list_field(DataType::Utf8, true));
    add("current_schemas", DataType::List(fields.clone()), Arc::new(move |a| {
        let v: Vec<Option<&str>> = if a.first() == Some(&ScalarValue::Boolean(Some(true))) { vec![Some("pg_catalog"), Some("public")] } else { vec![Some("public")] };
        let mut b = datafusion::arrow::array::ListBuilder::new(datafusion::arrow::array::StringBuilder::new());
        b.append_value(v);
        ScalarValue::List(Arc::new(b.finish()))
    }));
    add("current_setting", DataType::Utf8, Arc::new(|a| {
        let n = text(a, 0).unwrap_or_default();
        ScalarValue::Utf8(SETTINGS.iter().find(|s| s.0.eq_ignore_ascii_case(&n)).map(|s| s.1.to_string()))
    }));
    add("format_type", DataType::Utf8, Arc::new(|a| ScalarValue::Utf8(int(a, 0).map(|t| type_name(t, int(a, 1))))));
    let bare = |t: String| t.trim_start_matches("pg_catalog.").trim_start_matches("public.").trim_matches('"').to_string();
    add("to_regtype", DataType::Int64, Arc::new(move |a| {
        let t = text(a, 0).map(bare).unwrap_or_default();
        ScalarValue::Int64(TYPES.iter().find(|r| r.1 == t || r.4 == t).map(|r| r.0).or_else(|| TYPES.iter().find(|r| t.strip_suffix("[]").is_some_and(|t| r.1 == t || r.4 == t)).map(|r| r.5)))
    }));
    {
        let k = k.clone();
        add("to_regclass", DataType::Int64, Arc::new(move |a| ScalarValue::Int64(text(a, 0).map(bare).and_then(|t| k.rels.iter().find(|r| r.name == t).map(|r| r.oid)))));
    }
    add("quote_ident", DataType::Utf8, Arc::new(|a| ScalarValue::Utf8(text(a, 0).map(|t| quote_ident(&t)))));
    for n in ["pg_table_is_visible", "pg_type_is_visible", "pg_function_is_visible", "pg_collation_is_visible", "pg_opclass_is_visible", "pg_operator_is_visible", "has_schema_privilege", "has_database_privilege", "has_column_privilege", "has_any_column_privilege", "has_function_privilege", "pg_has_role"] {
        add(n, DataType::Boolean, Arc::new(|_| ScalarValue::from(true)));
    }
    {
        let k = k.clone();
        add("has_table_privilege", DataType::Boolean, Arc::new(move |a| {
            // Supports has_table_privilege(table, priv) and has_table_privilege(user, table, priv).
            let (user, tbl, priv_s) = if a.len() >= 3 {
                (text(a, 0).unwrap_or_else(|| k.user.clone()), text(a, 1), text(a, 2))
            } else {
                (k.user.clone(), text(a, 0), text(a, 1))
            };
            // (the table by its number or its name)
            let by_number = int(a, a.len().saturating_sub(2)).and_then(|o| k.rels.iter().find(|r| r.oid == o)).map(|r| r.name.clone());
            let Some(tbl_name) = by_number.or_else(|| tbl.map(|t| {
                let last = t.rsplit('.').next().unwrap_or(&t);
                last.strip_prefix('"').and_then(|x| x.strip_suffix('"')).map_or_else(|| last.to_ascii_lowercase(), str::to_string)
            })) else {
                return ScalarValue::from(false);
            };
            let bits = match priv_s.unwrap_or_default().to_ascii_uppercase().as_str() {
                "SELECT" => crate::rows::auth::PRIV_SELECT,
                "INSERT" => crate::rows::auth::PRIV_INSERT,
                "UPDATE" => crate::rows::auth::PRIV_UPDATE,
                "DELETE" => crate::rows::auth::PRIV_DELETE,
                "REFERENCES" => crate::rows::auth::PRIV_REFERENCES,
                "TRUNCATE" => crate::rows::auth::PRIV_TRUNCATE,
                _ => crate::rows::auth::PRIV_SELECT,
            };
            ScalarValue::from(k.acl.as_ref().is_none_or(|acl| {
                acl.user(&user).is_none_or(|u| u.superuser) || acl.has_priv(&user, &tbl_name, bits)
            }))
        }));
    }
    add("pg_is_in_recovery", DataType::Boolean, Arc::new(|_| ScalarValue::from(false)));
    for n in ["pg_relation_size", "pg_table_size", "pg_total_relation_size"] {
        let k = k.clone();
        add(n, DataType::Int64, Arc::new(move |a| ScalarValue::Int64(k.rels.iter().find(|r| int(a, 0) == Some(r.oid)).map(|r| r.bytes))));
    }
    let all: i64 = k.rels.iter().map(|r| r.bytes).sum();
    add("pg_database_size", DataType::Int64, Arc::new(move |_| ScalarValue::from(all)));
    for n in ["pg_indexes_size", "pg_stat_get_numscans", "pg_tablespace_size", "txid_current"] {
        add(n, DataType::Int64, Arc::new(|_| ScalarValue::from(0i64)));
    }
    add("pg_backend_pid", DataType::Int64, Arc::new(|_| ScalarValue::from(std::process::id() as i64)));
}

fn rows(table: &str, k: &Known) -> Vec<Row> {
    let yes = |b: bool| if b { "YES" } else { "NO" };
    // (what a program may touch: not the system's own)
    let named = |oid: i64| k.rels.iter().find(|r| r.oid == oid).map_or("", |r| r.name.as_str());
    let length = |t: i64| TYPES.iter().find(|x| x.0 == t).map_or(-1, |x| x.2);
    match table {
        // the words the parser knows
        "pg_get_keywords" => datafusion::sql::sqlparser::keywords::ALL_KEYWORDS
            .iter()
            .map(|w| w.to_lowercase())
            .map(|w| row! { word: w.as_str(), catcode: "U", barelabel: true, catdesc: "unreserved", baredesc: "can be bare label" })
            .collect(),
        "pg_namespace" => k.spaces.iter().map(|(o, n)| row! { oid: *o, nspname: n.as_str(), nspowner: OWNER }).collect(),
        "pg_database" => vec![row! { oid: 1i64, datname: DATABASE, datdba: OWNER, encoding: 6i64, datlocprovider: "c", datistemplate: false, datallowconn: true, datconnlimit: -1i64, dattablespace: 1663i64, datcollate: "C", datctype: "C" }],
        "pg_class" => k
            .rels
            .iter()
            .map(|r| row! { oid: r.oid, relname: r.name.as_str(), relnamespace: r.space, reltype: 0i64, reloftype: 0i64, relowner: k.role(k.owner(&r.name)), relam: 2i64, relfilenode: r.oid, reltablespace: 0i64, relpages: r.bytes / 8192, reltuples: r.rows.map_or(-1.0, |n| n as f64), relallvisible: 0i64, reltoastrelid: 0i64, relhasindex: k.indexes.iter().any(|x| x.rel == r.oid), relisshared: false, relpersistence: "p", relkind: r.kind, relnatts: r.schema.fields().len() as i64, relchecks: k.cons.iter().filter(|c| c.kind == "c" && c.rel == r.oid).count() as i64, relhasrules: false, relhastriggers: k.cons.iter().any(|c| c.kind == "f" && c.rel == r.oid), relhassubclass: false, relrowsecurity: false, relforcerowsecurity: false, relispopulated: true, relreplident: "d", relispartition: false, relrewrite: 0i64, relfrozenxid: 0i64, relminmxid: 0i64 })
            .collect(),
        "pg_attribute" => k
            .rels
            .iter()
            .flat_map(|r| {
                r.schema.fields().iter().enumerate().map(move |(i, f)| {
                    let (t, m) = type_of(r, i);
                    let own = r.meta.as_ref().map(|m| &m.columns[i]);
                    let _ = f;
                    row! { attrelid: r.oid, attname: f.name().as_str(), atttypid: t, attlen: length(t), attnum: i as i64 + 1, attcacheoff: -1i64, atttypmod: m, attndims: 0i64, attbyval: length(t) > 0, attalign: "i", attstorage: "p", attcompression: "", attnotnull: !f.is_nullable(), atthasdef: default_of(r, i).is_some(), atthasmissing: false, attidentity: if own.is_some_and(is_identity) { "a" } else { "" }, attgenerated: "", attisdropped: false, attislocal: true, attinhcount: 0i64, attstattarget: -1i64, attcollation: 0i64 }
                })
            })
            .collect(),
        "pg_type" => TYPES
            .iter()
            .flat_map(|&(o, n, len, cat, _, arr)| {
                let one = |o: i64, n: String, len: i64, cat: &str, elem: i64, arr: i64, input: String| row! { oid: o, typname: n.as_str(), typnamespace: CATALOG, typowner: OWNER, typlen: len, typbyval: (1..=8).contains(&len), typtype: "b", typcategory: cat, typispreferred: matches!(o, 16 | 25 | 26 | 701 | 1184 | 1186), typisdefined: true, typdelim: ",", typrelid: 0i64, typelem: elem, typarray: arr, typinput: input.as_str(), typalign: "i", typstorage: if len < 0 { "x" } else { "p" }, typnotnull: false, typbasetype: 0i64, typtypmod: -1i64, typndims: 0i64, typcollation: 0i64 };
                [one(o, n.to_string(), len, cat, 0, arr, format!("{n}in")), one(arr, format!("_{n}"), -1, "A", o, 0, "array_in".into())]
            })
            .collect(),
        "pg_roles" => std::iter::once((k.user.as_str(), false, true))
            .chain(k.others().map(|u| (u.name.as_str(), u.superuser, u.login)))
            .map(|(n, all, login)| row! { oid: k.role(n), rolname: n, rolsuper: all, rolinherit: true, rolcreaterole: all, rolcreatedb: false, rolcanlogin: login, rolreplication: false, rolconnlimit: -1i64, rolbypassrls: false })
            .collect(),
        "pg_user" => vec![row! { usename: k.user.as_str(), usesysid: OWNER, usecreatedb: false, usesuper: false, userepl: false, usebypassrls: false }],
        "pg_am" => vec![row! { oid: 2i64, amname: "heap", amhandler: "heap_tableam_handler", amtype: "t" }],
        "pg_tablespace" => vec![row! { oid: 1663i64, spcname: "pg_default", spcowner: OWNER }],
        "pg_settings" => SETTINGS.iter().map(|s| row! { name: s.0, setting: s.1, category: "SpeedyDB", context: "internal", vartype: "string", source: "default", boot_val: s.1, reset_val: s.1, pending_restart: false }).collect(),
        "pg_tables" => k.rels.iter().filter(|r| r.kind == "r").map(|r| row! { schemaname: k.space(r.space), tablename: r.name.as_str(), tableowner: k.owner(&r.name), hasindexes: k.indexes.iter().any(|x| x.rel == r.oid), hasrules: false, hastriggers: false, rowsecurity: false }).collect(),
        "pg_attrdef" => k.rels.iter().flat_map(|r| (0..r.schema.fields().len()).filter_map(move |i| Some(row! { oid: r.oid + 1 + i as i64, adrelid: r.oid, adnum: i as i64 + 1, adbin: default_of(r, i)? }))).collect(),
        "pg_index" => k.indexes.iter().map(|x| {
            let cols: Vec<i64> = x.ix.columns.iter().map(|c| *c as i64 + 1).collect();
            let none = list(&vec![0; cols.len()]);
            row! { indexrelid: x.oid, indrelid: x.rel, indnatts: cols.len() as i64, indnkeyatts: cols.len() as i64, indisunique: x.ix.unique, indnullsnotdistinct: false, indisprimary: x.ix.primary, indisexclusion: false, indimmediate: true, indisclustered: false, indisvalid: true, indcheckxmin: false, indisready: true, indislive: true, indisreplident: false, indkey: list(&cols), indcollation: none.clone(), indclass: none.clone(), indoption: none, indpred: x.ix.only.as_ref().and_then(|c| Some(super::partial::text(c, k.rels.iter().find(|r| r.oid == x.rel)?.meta.as_ref()?))) }
        }).collect(),
        "pg_description" => k.comments().map(|(of, n, text)| row! { objoid: of, classoid: oid_of("pg_catalog.pg_class"), objsubid: n, description: text }).collect(),
        "pg_indexes" => k.indexes.iter().map(|x| row! { schemaname: "public", tablename: named(x.rel), indexname: x.ix.name.as_str(), indexdef: x.text.as_str() }).collect(),
        "pg_constraint" => k.cons.iter().map(|c| {
            let mut r = row! { oid: c.oid, conname: c.name.as_str(), connamespace: PUBLIC, contype: c.kind, condeferrable: c.defer != Defer::Never, condeferred: c.defer == Defer::Deferred, convalidated: true, conrelid: c.rel, contypid: 0i64, conindid: c.index, conparentid: 0i64, confrelid: c.to.as_ref().map_or(0, |t| t.0), confupdtype: c.to.as_ref().map_or(" ", |t| rule(t.3).0), confdeltype: c.to.as_ref().map_or(" ", |t| rule(t.2).0), confmatchtype: if c.to.is_some() { "s" } else { " " }, conislocal: true, coninhcount: 0i64, connoinherit: true };
            if !c.columns.is_empty() {
                r.push(("conkey", list(&c.columns)));
            }
            if let Some(t) = &c.to {
                r.push(("confkey", list(&t.1)));
            }
            r
        }).collect(),
        "pg_sequence" => k.seqs.iter().map(|(o, s)| row! { seqrelid: *o, seqtypid: 20i64, seqstart: s.start, seqincrement: s.step, seqmax: s.max, seqmin: s.min, seqcache: 1i64, seqcycle: s.cycle }).collect(),
        "pg_sequences" => k.seqs.iter().map(|(_, s)| row! { schemaname: "public", sequencename: s.name.as_str(), sequenceowner: k.user.as_str(), data_type: "bigint", start_value: s.start, min_value: s.min, max_value: s.max, increment_by: s.step, cycle: s.cycle, cache_size: 1i64, last_value: s.called.then_some(s.last) }).collect(),
        // a sequence belongs to its column
        "pg_depend" => k.seqs.iter().filter_map(|(o, s)| {
            let (r, i) = k.rels.iter().find_map(|r| {
                let m = r.meta.as_ref().filter(|m| Some(m.number) == s.owner)?;
                Some((r, m.columns.iter().position(|c| c.default.as_ref().is_some_and(|d| d.contains(&s.name)))?))
            })?;
            Some(row! { classid: oid_of("pg_catalog.pg_class"), objid: *o, objsubid: 0i64, refclassid: oid_of("pg_catalog.pg_class"), refobjid: r.oid, refobjsubid: i as i64 + 1, deptype: if is_identity(&r.meta.as_ref()?.columns[i]) { "i" } else { "a" } })
        }).collect(),
        "schemata" => k.spaces.iter().map(|s| row! { catalog_name: DATABASE, schema_name: s.1.as_str(), schema_owner: k.user.as_str() }).collect(),
        "tables" => k.rels.iter().filter(|r| matches!(r.kind, "r" | "v")).map(|r| row! { table_catalog: DATABASE, table_schema: k.space(r.space), table_name: r.name.as_str(), table_type: if r.kind == "r" { "BASE TABLE" } else { "VIEW" }, is_insertable_into: yes(r.kind == "r") }).collect(),
        "views" => k.rels.iter().filter(|r| r.kind == "v").map(|r| row! { table_catalog: DATABASE, table_schema: k.space(r.space), table_name: r.name.as_str(), check_option: "NONE", is_updatable: "NO" }).collect(),
        "columns" => k.rels.iter().filter(|r| matches!(r.kind, "r" | "v")).flat_map(|r| (0..r.schema.fields().len()).map(move |i| {
            let f = r.schema.field(i);
            let (t, m) = type_of(r, i);
            let own = r.meta.as_ref().map(|m| &m.columns[i]);
            let ty = TYPES.iter().find(|x| x.0 == t);
            let bits = match t { 21 => Some(16i64), 23 => Some(32), 20 => Some(64), 700 => Some(24), 701 => Some(53), _ => None };
            let digits = (t == 1700 && m >= 4).then(|| ((m - 4) >> 16, (m - 4) & 0xffff));
            let id = own.is_some_and(is_identity);
            row! { table_catalog: DATABASE, table_schema: k.space(r.space), table_name: r.name.as_str(), column_name: f.name().as_str(), ordinal_position: i as i64 + 1, column_default: default_of(r, i), is_nullable: yes(f.is_nullable()), data_type: ty.map_or("ARRAY", |x| x.4), character_maximum_length: (t == 1043 && m > 4).then(|| m - 4), numeric_precision: bits.or(digits.map(|d| d.0)), numeric_precision_radix: bits.map(|_| 2i64).or(digits.map(|_| 10)), numeric_scale: digits.map(|d| d.1).or(matches!(t, 20 | 21 | 23).then_some(0)), datetime_precision: matches!(t, 1083 | 1114 | 1184).then_some(6i64), udt_catalog: DATABASE, udt_schema: "pg_catalog", udt_name: ty.map(|x| x.1.to_string()).or_else(|| TYPES.iter().find(|x| x.5 == t).map(|x| format!("_{}", x.1))).unwrap_or_default(), is_identity: yes(id), identity_generation: id.then_some("ALWAYS"), is_generated: "NEVER", is_updatable: yes(r.kind == "r") }
        })).collect(),
        "table_constraints" => k.cons.iter().map(|c| row! { constraint_catalog: DATABASE, constraint_schema: "public", constraint_name: c.name.as_str(), table_catalog: DATABASE, table_schema: "public", table_name: named(c.rel), constraint_type: match c.kind { "p" => "PRIMARY KEY", "u" => "UNIQUE", "f" => "FOREIGN KEY", _ => "CHECK" }, is_deferrable: yes(c.defer != Defer::Never), initially_deferred: yes(c.defer == Defer::Deferred), enforced: "YES" }).collect(),
        "key_column_usage" => k.cons.iter().filter(|c| c.kind != "c").flat_map(|c| c.columns.iter().enumerate().map(|(i, n)| row! { constraint_catalog: DATABASE, constraint_schema: "public", constraint_name: c.name.as_str(), table_catalog: DATABASE, table_schema: "public", table_name: named(c.rel), column_name: k.column(c.rel, *n), ordinal_position: i as i64 + 1, position_in_unique_constraint: c.to.as_ref().map(|_| i as i64 + 1) })).collect(),
        "constraint_column_usage" => k.cons.iter().flat_map(|c| {
            let (rel, cols) = c.to.as_ref().map_or((c.rel, &c.columns), |t| (t.0, &t.1));
            cols.iter().map(move |n| row! { table_catalog: DATABASE, table_schema: "public", table_name: named(rel), column_name: k.column(rel, *n), constraint_catalog: DATABASE, constraint_schema: "public", constraint_name: c.name.as_str() })
        }).collect(),
        "referential_constraints" => k.cons.iter().filter_map(|c| {
            let t = c.to.as_ref()?;
            let to = k.indexes.iter().find(|x| x.oid == c.index).map(|x| x.ix.name.as_str());
            Some(row! { constraint_catalog: DATABASE, constraint_schema: "public", constraint_name: c.name.as_str(), unique_constraint_catalog: DATABASE, unique_constraint_schema: "public", unique_constraint_name: to, match_option: "NONE", update_rule: rule(t.3).1, delete_rule: rule(t.2).1 })
        }).collect(),
        "check_constraints" => k.cons.iter().filter(|c| c.kind == "c").map(|c| row! { constraint_catalog: DATABASE, constraint_schema: "public", constraint_name: c.name.as_str(), check_clause: c.text.trim_start_matches("CHECK ") }).collect(),
        "sequences" => k.seqs.iter().map(|(_, s)| row! { sequence_catalog: DATABASE, sequence_schema: "public", sequence_name: s.name.as_str(), data_type: "bigint", numeric_precision: 64i64, start_value: s.start.to_string(), minimum_value: s.min.to_string(), maximum_value: s.max.to_string(), increment: s.step.to_string(), cycle_option: yes(s.cycle) }).collect(),
        "pg_views" => k.rels.iter().filter(|r| r.kind == "v").map(|r| row! { schemaname: k.space(r.space), viewname: r.name.as_str(), viewowner: k.user.as_str() }).collect(),
        "pg_stat_user_tables" => k.rels.iter().filter(|r| r.space != CATALOG).map(|r| row! { relid: r.oid, schemaname: k.space(r.space), relname: r.name.as_str(), n_live_tup: r.rows.unwrap_or(0) as i64, n_dead_tup: 0i64 }).collect(),
        "pg_stat_replication" => match &k.repl {
            Some((addr, primary_lsn, standby_lsn, sync)) => {
                let p = primary_lsn.to_string();
                let s = standby_lsn.to_string();
                let lag = primary_lsn.saturating_sub(*standby_lsn) as i64;
                let sync_state = if *sync { "sync" } else { "async" };
                vec![row! {
                    pid: std::process::id() as i64,
                    usesysid: OWNER,
                    usename: "replicator",
                    application_name: "speedydb-standby",
                    client_addr: addr.as_str(),
                    state: "streaming",
                    sync_state: sync_state,
                    sent_lsn: p.as_str(),
                    write_lsn: s.as_str(),
                    flush_lsn: s.as_str(),
                    replay_lsn: s.as_str(),
                    lag_lsn: lag
                }]
            }
            None => Vec::new(),
        },
        _ => Vec::new(),
    }
}

impl Known {
    fn space(&self, oid: i64) -> &str {
        self.spaces.iter().find(|s| s.0 == oid).map_or("", |s| s.1.as_str())
    }

    fn column(&self, rel: i64, n: i64) -> &str {
        self.rels.iter().find(|r| r.oid == rel).map_or("", |r| r.schema.field(n as usize - 1).name())
    }

    /// Indexes, rules and sequences of the application tables.
    fn add_rules(&mut self, seqs: Vec<Seq>) {
        let own: Vec<(i64, i64, Arc<Meta>)> = self.rels.iter().filter_map(|r| Some((r.oid, r.space, r.meta.clone()?))).collect();
        let empty: SchemaRef = Arc::new(Schema::empty());
        let names = |m: &Meta, c: &[usize]| c.iter().map(|c| quote_ident(&m.columns[*c].name)).collect::<Vec<_>>().join(", ");
        let places = |c: &[usize]| c.iter().map(|c| *c as i64 + 1).collect::<Vec<_>>();
        for (rel, space, m) in &own {
            for ix in &m.indexes {
                let oid = oid_of(&format!("public.{}", ix.name));
                let cols = ix
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(pos, c)| ix.fn_at(pos).wrap_name(&quote_ident(&m.columns[*c].name)))
                    .collect::<Vec<_>>()
                    .join(", ");
                let text = format!("CREATE {}INDEX {} ON public.{} USING btree ({cols}){}", if ix.unique { "UNIQUE " } else { "" }, quote_ident(&ix.name), quote_ident(&m.name), ix.only.as_ref().map_or(String::new(), |c| format!(" WHERE {}", super::partial::text(c, m))));
                let schema = Arc::new(Schema::new(ix.columns.iter().map(|c| Field::new(&m.columns[*c].name, DataType::Int64, true)).collect::<Vec<_>>()));
                let _ = schema;
                self.rels.push(Rel { meta: None, oid, space: *space, name: ix.name.clone(), kind: "i", schema: empty.clone(), rows: None, bytes: 0 });
                self.indexes.push(Ix { oid, rel: *rel, ix: ix.clone(), text });
                // (`CREATE UNIQUE INDEX` is a rule too here)
                if ix.unique && ix.only.is_none() && ix.is_plain() {
                    let (kind, word) = if ix.primary { ("p", "PRIMARY KEY") } else { ("u", "UNIQUE") };
                    self.cons.push(Con { oid: oid_of(&format!("con.{}.{}", m.name, ix.name)), name: ix.name.clone(), kind, rel: *rel, index: oid, columns: places(&ix.columns), to: None, text: format!("{word} ({cols})"), defer: Defer::Never });
                }
            }
            for (n, e) in &m.checks {
                let used = (0..m.columns.len()).filter(|c| super::apptables::mentions(e, &m.columns[*c].name)).collect::<Vec<_>>();
                self.cons.push(Con { oid: oid_of(&format!("con.{}.{n}", m.name)), name: n.clone(), kind: "c", rel: *rel, index: 0, columns: places(&used), to: None, text: format!("CHECK (({e}))"), defer: Defer::Never });
            }
        }
        for (rel, _, m) in &own {
            for p in &m.pointers {
                let Some((to, _, t)) = own.iter().find(|x| x.2.number == p.to) else { continue };
                let index = t.indexes.iter().find(|i| i.unique && i.columns.len() == p.to_columns.len() && p.to_columns.iter().all(|c| i.columns.contains(c))).map_or(0, |i| oid_of(&format!("public.{}", i.name)));
                let mut text = format!("FOREIGN KEY ({}) REFERENCES {}({})", names(m, &p.columns), quote_ident(&t.name), names(t, &p.to_columns));
                for (word, how) in [("UPDATE", p.on_update), ("DELETE", p.on_delete)] {
                    if how != Then::Refuse {
                        text += &format!(" ON {word} {}", rule(how).1);
                    }
                }
                text += match p.defer {
                    Defer::Never => "",
                    Defer::Immediate => " DEFERRABLE",
                    Defer::Deferred => " DEFERRABLE INITIALLY DEFERRED",
                };
                self.cons.push(Con { oid: oid_of(&format!("con.{}.{}", m.name, p.name)), name: p.name.clone(), kind: "f", rel: *rel, index, columns: places(&p.columns), to: Some((*to, places(&p.to_columns), p.on_delete, p.on_update)), text, defer: p.defer });
            }
        }
        for s in seqs {
            let oid = oid_of(&format!("public.{}", s.name));
            self.rels.push(Rel { meta: None, oid, space: PUBLIC, name: s.name.clone(), kind: "S", schema: empty.clone(), rows: None, bytes: 0 });
            self.seqs.push((oid, s));
        }
    }
}

impl SqlEngine {
    async fn known(&self, user: &str, me: Option<&str>, acl: Option<Arc<crate::rows::auth::Acl>>) -> Known {
        // a user who is no superuser sees the tables they have a right on
        let rights = acl.clone();
        let seen = |n: &str| me.zip(rights.as_ref()).is_none_or(|(u, a)| a.sees(u, n));
        let repl = {
            let addr = self.repl.standby_addr.lock().unwrap().clone();
            addr.map(|a| {
                (
                    a,
                    self.repl.primary_lsn.load(std::sync::atomic::Ordering::SeqCst),
                    self.repl.standby_lsn.load(std::sync::atomic::Ordering::SeqCst),
                    self.repl.sync_enabled.load(std::sync::atomic::Ordering::SeqCst),
                )
            })
        };
        let mut k = Known { cons: Vec::new(), indexes: Vec::new(), seqs: Vec::new(), rels: Vec::new(), spaces: vec![(CATALOG, "pg_catalog".into()), (PUBLIC, "public".into())], user: user.to_string(), acl, repl };
        for (t, spec) in TABLES {
            k.rels.push(Rel { meta: None, oid: oid_of(&format!("pg_catalog.{t}")), space: CATALOG, name: t.to_string(), kind: "r", schema: columns(spec), rows: None, bytes: 0 });
        }
        let options = self.ctx.copied_config();
        let options = options.options();
        let Some(cat) = self.ctx.catalog(&options.catalog.default_catalog) else { return k };
        for sn in cat.schema_names().into_iter().filter(|s| s != "rowids") {
            let Some(s) = cat.schema(&sn) else { continue };
            let space = if sn == "public" { PUBLIC } else { oid_of(&sn) };
            if sn != "public" {
                k.spaces.push((space, sn.clone()));
            }
            let mut names = s.table_names();
            names.sort();
            for n in names.into_iter().filter(|n| !n.starts_with("__") && seen(n)) {
                let Ok(Some(t)) = s.table(&n).await else { continue };
                let g = t.downcast_ref::<crate::gtable::sql::GTableProvider>();
                let kind = if t.table_type() == datafusion::datasource::TableType::View { "v" } else { "r" };
                let meta = t.downcast_ref::<RowsProvider>().map(|r| r.table.meta());
                k.rels.push(Rel { meta, oid: oid_of(&format!("{sn}.{n}")), space, name: n, kind, schema: t.schema(), rows: g.map(|g| g.table.rows()), bytes: g.map_or(0, |g| dir_bytes(&g.table.dir)) });
            }
        }
        k.add_rules(self.rows.get().map(|r| r.seqs()).unwrap_or_default());
        // two names with one number: the later one moves on
        let mut seen = std::collections::HashSet::new();
        for r in &mut k.rels {
            while !seen.insert(r.oid) {
                r.oid += 1;
            }
        }
        k
    }

    /// Answers a question about the system (`answers`).
    pub fn system_query(&self, session: &Session, st: &Statement, user: &str) -> Result<SqlOutput, SqlError> {
        let me = session.user.as_deref();
        match &session.rows {
            Some(x) => VIEW.sync_scope(x.view(), || self.system_answer(st, user, me, Some(x.acl()))),
            None => self.system_answer(st, user, me, self.rows_store().map(|s| s.acl())),
        }
    }

    fn system_answer(&self, st: &Statement, user: &str, me: Option<&str>, acl: Option<Arc<crate::rows::auth::Acl>>) -> Result<SqlOutput, SqlError> {
        let mut st = st.clone();
        let run = async {
            let known = Arc::new(self.known(user, me, acl).await);
            super::pgshape::reshape(&mut st);
            let _ = VisitMut::visit(&mut st, &mut Plain(&known));
            let config = SessionConfig::new().with_target_partitions(1).with_default_catalog_and_schema(DATABASE, "pg_catalog").with_information_schema(false);
            let ctx = SessionContext::new_with_config(config);
            let schema = Arc::new(MemorySchemaProvider::new());
            let wanted: HashMap<String, ()> = names(&st).0.iter().map(|n| (part(n, 0), ())).collect();
            let info = Arc::new(MemorySchemaProvider::new());
            for (tables, to) in [(TABLES, &schema), (INFO, &info)] {
                for (t, spec) in tables.iter().filter(|t| wanted.contains_key(t.0)) {
                    let s = columns(spec);
                    let b = batch(&s, &rows(t, &known))?;
                    to.register_table(t.to_string(), Arc::new(datafusion::datasource::MemTable::try_new(s, vec![vec![b]])?))?;
                }
            }
            ctx.catalog(DATABASE).expect("the default catalog").register_schema("information_schema", info)?;
            ctx.catalog(DATABASE).expect("the default catalog").register_schema("pg_catalog", schema)?;
            super::pgforms::register(&ctx)?;
            functions(&ctx, &known);
            let df = ctx.sql(&st.to_string()).await?;
            let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
            let batches = df.collect().await?;
            let n: usize = batches.iter().map(|b| b.num_rows()).sum();
            Ok(SqlOutput { schema, batches, fast_path_aggregates: 0, tag: format!("SELECT {n}"), explain: None })
        };
        self.rt.block_on(run).map_err(|e: datafusion::error::DataFusionError| SqlError::Failed(e.to_string()))
    }
}

/// `public.` taken off the table a statement changes: durable tables are known by their name alone.
pub fn without_public(st: &mut Statement) -> bool {
    let mut any = false;
    let _ = ast::visit_relations_mut(st, |n| {
        if n.0.len() == 2 && part(n, 1) == "public" && matches!(n.0[0], ObjectNamePart::Identifier(_)) {
            n.0.remove(0);
            any = true;
        }
        ControlFlow::<()>::Continue(())
    });
    any
}
