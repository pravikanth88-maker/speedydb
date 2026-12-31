// PostgreSQL's system tables (`pg_catalog`), for clients that browse a server with them: DBeaver,
// JDBC, psql's \d. They are built for each question from the tables there are, in a session of
// their own, so nothing here touches the user's tables or how their queries run. What SpeedyDB
// does not have (indexes, constraints, procedures, triggers ..) is an empty table, not an error.

use super::{SqlEngine, SqlError, SqlOutput, pg_type_mod, pg_type_oid};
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

/// The tables: columns are whole numbers unless `:t` (text), `:b` (yes or no) or `:f` (double).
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
    ("pg_constraint", "oid conname:t connamespace contype:t condeferrable:b condeferred:b convalidated:b conrelid contypid conindid conparentid confrelid confupdtype:t confdeltype:t confmatchtype:t conislocal:b coninhcount connoinherit:b conkey:t confkey:t conpfeqop:t conppeqop:t conffeqop:t confdelsetcols:t conexclop:t conbin:t"),
    ("pg_index", "indexrelid indrelid indnatts indnkeyatts indisunique:b indnullsnotdistinct:b indisprimary:b indisexclusion:b indimmediate:b indisclustered:b indisvalid:b indcheckxmin:b indisready:b indislive:b indisreplident:b indkey:t indcollation:t indclass:t indoption:t indexprs:t indpred:t"),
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
    ("lower_case_table_names", "0"),
];

struct Rel {
    oid: i64,
    space: i64,
    name: String,
    /// `r`: a table, `v`: a view
    kind: &'static str,
    schema: SchemaRef,
    rows: Option<usize>,
    bytes: i64,
}

/// What the functions look up.
struct Known {
    rels: Vec<Rel>,
    spaces: Vec<(i64, String)>,
    user: String,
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
        Some((n, _)) => Field::new(n, DataType::Float64, true),
    };
    Arc::new(Schema::new(spec.split(' ').map(one).collect::<Vec<_>>()))
}

/// Rows as (column, value); columns not named are NULL.
type Row = Vec<(&'static str, ScalarValue)>;

fn batch(schema: &SchemaRef, rows: &[Row]) -> DFResult<RecordBatch> {
    let cols = schema.fields().iter().map(|f| {
        let vals = rows.iter().map(|r| r.iter().find(|(n, _)| n == f.name()).map(|(_, v)| v));
        let a: ArrayRef = match f.data_type() {
            DataType::Int64 => Arc::new(vals.map(|v| if let Some(ScalarValue::Int64(x)) = v { *x } else { None }).collect::<Int64Array>()),
            DataType::Boolean => Arc::new(vals.map(|v| if let Some(ScalarValue::Boolean(x)) = v { *x } else { None }).collect::<BooleanArray>()),
            DataType::Float64 => Arc::new(vals.map(|v| if let Some(ScalarValue::Float64(x)) = v { *x } else { None }).collect::<Float64Array>()),
            _ => Arc::new(vals.map(|v| if let Some(ScalarValue::Utf8(x)) = v { x.as_deref() } else { None }).collect::<StringArray>()),
        };
        debug_assert_eq!(a.data_type(), f.data_type());
        a
    });
    Ok(RecordBatch::try_new(schema.clone(), cols.collect())?)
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
    part(n, 1) == "pg_catalog" || n.0.len() == 1 && TABLES.iter().any(|t| t.0 == part(n, 0))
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

const FUNCTIONS: &[&str] = &["version", "current_database", "current_catalog", "current_schema", "current_schemas", "session_user", "current_user", "user", "current_setting", "format_type", "quote_ident", "obj_description", "shobj_description", "col_description", "txid_current"];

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
            }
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
        match e {
            Expr::Function(f) if f.name.0.len() > 1 && part(&f.name, f.name.0.len() - 1) == "pg_catalog" => {
                f.name.0.remove(0);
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
        return format!("{}[]", t.4);
    }
    match (TYPES.iter().find(|t| t.0 == oid), modifier.filter(|m| *m >= 4)) {
        (Some(t), Some(m)) if oid == 1700 => format!("{}({},{})", t.4, (m - 4) >> 16, (m - 4) & 0xffff),
        (Some(t), _) => t.4.to_string(),
        (None, _) => "???".into(),
    }
}

fn quote_ident(s: &str) -> String {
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
    for n in ["session_user", "current_user", "user", "pg_get_userbyid"] {
        add(n, DataType::Utf8, string(&k.user));
    }
    add("pg_encoding_to_char", DataType::Utf8, string("UTF8"));
    // nothing here has a comment, a default, a constraint, an index or a rule
    for n in ["pg_get_expr", "pg_get_partkeydef", "pg_get_constraintdef", "pg_get_indexdef", "pg_get_viewdef", "pg_get_functiondef", "pg_get_triggerdef", "pg_get_ruledef", "pg_get_serial_sequence", "obj_description", "shobj_description", "col_description", "pg_tablespace_location"] {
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
    add("quote_ident", DataType::Utf8, Arc::new(|a| ScalarValue::Utf8(text(a, 0).map(|t| quote_ident(&t)))));
    for n in ["pg_table_is_visible", "pg_type_is_visible", "pg_function_is_visible", "has_table_privilege", "has_schema_privilege", "has_database_privilege", "has_column_privilege", "has_any_column_privilege", "has_function_privilege", "pg_has_role"] {
        add(n, DataType::Boolean, Arc::new(|_| ScalarValue::from(true)));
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
    let types = |f: &Field| (pg_type_oid(f.data_type()) as i64, pg_type_mod(f.data_type()) as i64);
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
            .map(|r| row! { oid: r.oid, relname: r.name.as_str(), relnamespace: r.space, reltype: 0i64, reloftype: 0i64, relowner: OWNER, relam: 2i64, relfilenode: r.oid, reltablespace: 0i64, relpages: r.bytes / 8192, reltuples: r.rows.map_or(-1.0, |n| n as f64), relallvisible: 0i64, reltoastrelid: 0i64, relhasindex: false, relisshared: false, relpersistence: "p", relkind: r.kind, relnatts: r.schema.fields().len() as i64, relchecks: 0i64, relhasrules: false, relhastriggers: false, relhassubclass: false, relrowsecurity: false, relforcerowsecurity: false, relispopulated: true, relreplident: "d", relispartition: false, relrewrite: 0i64, relfrozenxid: 0i64, relminmxid: 0i64 })
            .collect(),
        "pg_attribute" => k
            .rels
            .iter()
            .flat_map(|r| {
                r.schema.fields().iter().enumerate().map(move |(i, f)| {
                    let (t, m) = types(f);
                    row! { attrelid: r.oid, attname: f.name().as_str(), atttypid: t, attlen: length(t), attnum: i as i64 + 1, attcacheoff: -1i64, atttypmod: m, attndims: 0i64, attbyval: length(t) > 0, attalign: "i", attstorage: "p", attcompression: "", attnotnull: !f.is_nullable(), atthasdef: false, atthasmissing: false, attidentity: "", attgenerated: "", attisdropped: false, attislocal: true, attinhcount: 0i64, attstattarget: -1i64, attcollation: 0i64 }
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
        "pg_roles" => vec![row! { oid: OWNER, rolname: k.user.as_str(), rolsuper: false, rolinherit: true, rolcreaterole: false, rolcreatedb: false, rolcanlogin: true, rolreplication: false, rolconnlimit: -1i64, rolbypassrls: false }],
        "pg_user" => vec![row! { usename: k.user.as_str(), usesysid: OWNER, usecreatedb: false, usesuper: false, userepl: false, usebypassrls: false }],
        "pg_am" => vec![row! { oid: 2i64, amname: "heap", amhandler: "heap_tableam_handler", amtype: "t" }],
        "pg_tablespace" => vec![row! { oid: 1663i64, spcname: "pg_default", spcowner: OWNER }],
        "pg_settings" => SETTINGS.iter().map(|s| row! { name: s.0, setting: s.1, category: "SpeedyDB", context: "internal", vartype: "string", source: "default", boot_val: s.1, reset_val: s.1, pending_restart: false }).collect(),
        "pg_tables" => k.rels.iter().filter(|r| r.kind == "r").map(|r| row! { schemaname: k.space(r.space), tablename: r.name.as_str(), tableowner: k.user.as_str(), hasindexes: false, hasrules: false, hastriggers: false, rowsecurity: false }).collect(),
        "pg_views" => k.rels.iter().filter(|r| r.kind == "v").map(|r| row! { schemaname: k.space(r.space), viewname: r.name.as_str(), viewowner: k.user.as_str() }).collect(),
        "pg_stat_user_tables" => k.rels.iter().filter(|r| r.space != CATALOG).map(|r| row! { relid: r.oid, schemaname: k.space(r.space), relname: r.name.as_str(), n_live_tup: r.rows.unwrap_or(0) as i64, n_dead_tup: 0i64 }).collect(),
        _ => Vec::new(),
    }
}

impl Known {
    fn space(&self, oid: i64) -> &str {
        self.spaces.iter().find(|s| s.0 == oid).map_or("", |s| s.1.as_str())
    }
}

impl SqlEngine {
    async fn known(&self, user: &str) -> Known {
        let mut k = Known { rels: Vec::new(), spaces: vec![(CATALOG, "pg_catalog".into()), (PUBLIC, "public".into())], user: user.to_string() };
        for (t, spec) in TABLES {
            k.rels.push(Rel { oid: oid_of(&format!("pg_catalog.{t}")), space: CATALOG, name: t.to_string(), kind: "r", schema: columns(spec), rows: None, bytes: 0 });
        }
        let options = self.ctx.copied_config();
        let options = options.options();
        let Some(cat) = self.ctx.catalog(&options.catalog.default_catalog) else { return k };
        for sn in cat.schema_names() {
            let Some(s) = cat.schema(&sn) else { continue };
            let space = if sn == "public" { PUBLIC } else { oid_of(&sn) };
            if sn != "public" {
                k.spaces.push((space, sn.clone()));
            }
            let mut names = s.table_names();
            names.sort();
            for n in names.into_iter().filter(|n| !n.starts_with("__")) {
                let Ok(Some(t)) = s.table(&n).await else { continue };
                let g = t.downcast_ref::<crate::gtable::sql::GTableProvider>();
                let kind = if t.table_type() == datafusion::datasource::TableType::View { "v" } else { "r" };
                k.rels.push(Rel { oid: oid_of(&format!("{sn}.{n}")), space, name: n, kind, schema: t.schema(), rows: g.map(|g| g.table.rows()), bytes: g.map_or(0, |g| dir_bytes(&g.table.dir)) });
            }
        }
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
    pub fn system_query(&self, st: &Statement, user: &str) -> Result<SqlOutput, SqlError> {
        let mut st = st.clone();
        let run = async {
            let known = Arc::new(self.known(user).await);
            let _ = VisitMut::visit(&mut st, &mut Plain(&known));
            let config = SessionConfig::new().with_target_partitions(1).with_default_catalog_and_schema(DATABASE, "pg_catalog").with_information_schema(false);
            let ctx = SessionContext::new_with_config(config);
            let schema = Arc::new(MemorySchemaProvider::new());
            let wanted: HashMap<String, ()> = names(&st).0.iter().map(|n| (part(n, 0), ())).collect();
            for (t, spec) in TABLES.iter().filter(|t| wanted.contains_key(t.0)) {
                let s = columns(spec);
                let b = batch(&s, &rows(t, &known))?;
                schema.register_table(t.to_string(), Arc::new(datafusion::datasource::MemTable::try_new(s, vec![vec![b]])?))?;
            }
            ctx.catalog(DATABASE).expect("the default catalog").register_schema("pg_catalog", schema)?;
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
