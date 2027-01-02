// Npgsql and Entity Framework Core against a PostgreSQL server; PG* variables say which.
// Each step prints ok or FAIL; the exit code is 0 if all passed.
using System.ComponentModel.DataAnnotations;
using System.ComponentModel.DataAnnotations.Schema;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Infrastructure;
using Microsoft.EntityFrameworkCore.Migrations;
using Microsoft.EntityFrameworkCore.Migrations.Operations;
using Microsoft.EntityFrameworkCore.Storage;
using Npgsql;
using NpgsqlTypes;

static string Env(string n) => Environment.GetEnvironmentVariable(n);
var cs = $"Host={Env("PGHOST")};Port={Env("PGPORT")};Username={Env("PGUSER")};Password={Env("PGPASSWORD")};Database={Env("PGDATABASE")};Timeout=10;Command Timeout=20";
var source = new NpgsqlDataSourceBuilder(cs).EnableDynamicJson().Build();
Shop.Source = source;
int all = 0, good = 0;

void Step(string name, Action run)
{
    all++;
    try { run(); good++; Console.WriteLine($"  ok   {name}"); }
    catch (Exception e)
    {
        var inner = e; while (inner.InnerException != null) inner = inner.InnerException;
        var line = new System.Diagnostics.StackTrace(e, true).GetFrames().Select(f => f.GetFileLineNumber()).FirstOrDefault(l => l > 0);
        Console.WriteLine($"  FAIL {name} line {line} {inner.GetType().Name} {inner.Message.Replace("\n", " ").Replace("\r", "")}");
    }
}
void Is<T>(T got, T want) { if (!EqualityComparer<T>.Default.Equals(got, want)) throw new Exception($"got {got}, want {want}"); }
void Run(string sql) { using var c = source.CreateCommand(sql); c.ExecuteNonQuery(); }

// ---- Npgsql itself

Step("npgsql_types", () =>
{
    Run("CREATE TABLE raw (id INT PRIMARY KEY, b BOOLEAN, s SMALLINT, l BIGINT, r REAL, d DOUBLE PRECISION, n NUMERIC(12,3), t TEXT, v VARCHAR(9), u UUID, j JSONB, y BYTEA, da DATE, ts TIMESTAMP, tz TIMESTAMPTZ)");
    var u = Guid.NewGuid(); var now = new DateTime(2026, 5, 1, 12, 30, 15, DateTimeKind.Utc).AddTicks(1234560);
    using var c = source.CreateCommand("INSERT INTO raw VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15)");
    object[] v = [1, true, (short)-3, 1L << 40, 1.5f, -2.25, 1234567.125m, "täxt", "nine", u, null, new byte[] { 0, 1, 255 }, new DateOnly(1999, 12, 31), DateTime.SpecifyKind(now, DateTimeKind.Unspecified), now];
    for (int i = 0; i < v.Length; i++) c.Parameters.Add(i == 10 ? new NpgsqlParameter { Value = "{\"a\": [1, 2]}", NpgsqlDbType = NpgsqlDbType.Jsonb } : new NpgsqlParameter { Value = v[i] });
    Is(c.ExecuteNonQuery(), 1);
    using var q = source.CreateCommand("SELECT * FROM raw WHERE id = $1"); q.Parameters.Add(new NpgsqlParameter<int> { TypedValue = 1 });
    using var r = q.ExecuteReader(); Is(r.Read(), true);
    for (int i = 0; i < v.Length; i++)
        if (i == 11) Is(Convert.ToHexString((byte[])r[i]), "0001FF");
        else if (i == 10) Is(r.GetString(i), "{\"a\": [1, 2]}");
        else if (i == 12) Is(r.GetFieldValue<DateOnly>(i), (DateOnly)v[i]);
        else Is(r[i], v[i]);
});
Step("npgsql_nulls", () =>
{
    using var c = source.CreateCommand("INSERT INTO raw (id, n, tz, u) VALUES (2, $1, $2, $3) RETURNING n IS NULL, tz, u");
    c.Parameters.Add(new NpgsqlParameter { Value = DBNull.Value, NpgsqlDbType = NpgsqlDbType.Numeric });
    c.Parameters.Add(new NpgsqlParameter { Value = DBNull.Value, NpgsqlDbType = NpgsqlDbType.TimestampTz });
    c.Parameters.Add(new NpgsqlParameter { Value = DBNull.Value, NpgsqlDbType = NpgsqlDbType.Uuid });
    using var r = c.ExecuteReader(); r.Read(); Is(r.GetBoolean(0) && r.IsDBNull(1) && r.IsDBNull(2), true);
});
Step("npgsql_batch_and_prepared", () =>
{
    using var con = source.OpenConnection();
    using var tx = con.BeginTransaction();
    using (var b = new NpgsqlBatch(con, tx))
    {
        for (int i = 10; i < 30; i++) b.BatchCommands.Add(new NpgsqlBatchCommand("INSERT INTO raw (id, t) VALUES ($1, $2)") { Parameters = { new() { Value = i }, new() { Value = $"t{i}" } } });
        Is(b.ExecuteNonQuery(), 20);
    }
    using var c = new NpgsqlCommand("SELECT t FROM raw WHERE id = $1", con, tx) { Parameters = { new() { NpgsqlDbType = NpgsqlDbType.Integer } } };
    c.Prepare();
    for (int i = 10; i < 30; i++) { c.Parameters[0].Value = i; Is((string)c.ExecuteScalar(), $"t{i}"); }
    tx.Rollback();
    Is((long)new NpgsqlCommand("SELECT count(*) FROM raw", con).ExecuteScalar(), 2L);
});
Step("npgsql_any_of_a_list", () =>
{
    using var c = source.CreateCommand("SELECT count(*) FROM raw WHERE id = ANY($1)"); c.Parameters.Add(new NpgsqlParameter { Value = new[] { 1, 2, 3 } });
    Is((long)c.ExecuteScalar(), 2L);
});
Step("npgsql_copy", () =>
{
    using var con = source.OpenConnection();
    using (var w = con.BeginBinaryImport("COPY raw (id, t, n, tz) FROM STDIN (FORMAT BINARY)"))
    {
        for (int i = 100; i < 1100; i++) { w.StartRow(); w.Write(i); w.Write($"c{i}"); w.Write(i / 4m); w.Write(DateTime.UnixEpoch, NpgsqlDbType.TimestampTz); }
        w.Complete();
    }
    Is((decimal)new NpgsqlCommand("SELECT sum(n) FROM raw WHERE id >= 100", con).ExecuteScalar(), Enumerable.Range(100, 1000).Sum(i => i / 4m));
});
Step("npgsql_error", () =>
{
    try { Run("INSERT INTO raw (id) VALUES (1)"); throw new Exception("no error"); }
    catch (PostgresException e) { Is((e.SqlState, e.ConstraintName, e.TableName), ("23505", "raw_pkey", "raw")); }
});

// ---- Entity Framework

Step("ef_make_the_schema", () => { using var db = new Shop(); db.GetService<IRelationalDatabaseCreator>().CreateTables(); });
Step("ef_add", () =>
{
    using var db = new Shop();
    var tags = Enumerable.Range(0, 3).Select(i => new Tag { Name = $"t{i}" }).ToList();
    for (int i = 0; i < 8; i++)
    {
        var a = new Author { Name = $"a{i}", Email = i == 0 ? null : $"a{i}@x.org", Born = new DateOnly(1980, 1, i + 1), Extra = new Extra { N = i, Deep = "y" }, Level = (Level)(i % 2) };
        for (int k = 0; k < i % 4; k++) a.Books.Add(new Book { Title = $"b{k}", Price = i + 0.5m, Rating = k == 0 ? null : k / 3.0, Pages = 100 * (k + 1), Tags = tags.Take(k + 1).ToList() });
        db.Add(a);
    }
    db.SaveChanges();
    Is((db.Authors.Count(), db.Books.Count(), db.Authors.All(a => a.Id > 0)), (8, 12, true));
});
Step("ef_read_back", () =>
{
    using var db = new Shop();
    var a = db.Authors.Single(a => a.Name == "a3");
    Is((a.Born, a.Extra.N, a.Extra.Deep, a.Key != Guid.Empty, a.Made.Kind, a.Level), (new DateOnly(1980, 1, 4), 3, "y", true, DateTimeKind.Utc, Level.High));
});
Step("ef_questions", () =>
{
    using var db = new Shop();
    Is(string.Join(",", db.Authors.OrderByDescending(a => a.Id).Skip(2).Take(2).Select(a => a.Name)), "a5,a4");
    var g = db.Books.GroupBy(b => b.Author.Name).Select(g => new { g.Key, N = g.Count(), Total = g.Sum(b => b.Price) }).Where(x => x.N > 1).OrderByDescending(x => x.Total).ThenBy(x => x.Key).First();
    Is((g.Key, g.N, g.Total), ("a7", 3, 22.5m));
    Is((db.Books.Max(b => b.Price), db.Books.Average(b => b.Pages) > 166, db.Books.Sum(b => b.Rating)), (7.5m, true, db.Books.ToList().Sum(b => b.Rating)));
    var names = new[] { "a1", "a2" };
    Is(db.Authors.Count(a => names.Contains(a.Name)), 2);
    Is(db.Authors.Count(a => a.Name.StartsWith("a") && a.Email.ToLower().Contains("x.org")), 7);
    Is(db.Authors.Count(a => EF.Functions.ILike(a.Name, "A1%")), 1);
    Is(db.Authors.Count(a => a.Books.Any()), 6);
    Is(db.Authors.Count(a => a.Extra.N == 4), 1);
    Is(db.Authors.Count(a => a.Born.Year == 1980 && a.Born >= new DateOnly(1980, 1, 3)), 6);
    Is(db.Authors.Where(a => a.Name == "a3").Select(a => a.Books.OrderByDescending(b => b.Pages).Select(b => b.Title).FirstOrDefault()).Single(), "b2");
    Is(db.Authors.Select(a => a.Email ?? "-").Count(e => e == "-"), 1);
});
Step("ef_relations", () =>
{
    using var db = new Shop();
    Is(db.Authors.Include(a => a.Books).ThenInclude(b => b.Tags).OrderBy(a => a.Id).ToList().Sum(a => a.Books.Sum(b => b.Tags.Count)), 20);
    Is(db.Authors.AsSplitQuery().Include(a => a.Books).ThenInclude(b => b.Tags).ToList().Sum(a => a.Books.Sum(b => b.Tags.Count)), 20);
    var one = db.Authors.Single(a => a.Name == "a2"); db.Entry(one).Collection(a => a.Books).Load(); Is(one.Books.Count, 2);
    Is(db.Tags.Count(t => t.Books.Any(b => b.Author.Name == "a3")), 3);
    Is(db.Authors.Select(a => new { a.Name, Top = a.Books.OrderBy(b => b.Title).Take(1).ToList() }).ToList().Count(x => x.Top.Count == 1), 6);
});
Step("ef_change_and_delete", () =>
{
    using var db = new Shop();
    var a = db.Authors.Include(a => a.Books).Single(a => a.Name == "a7"); a.Name = "seven"; a.Extra = new Extra { N = 70 }; a.Books[0].Price += 1; db.Remove(a.Books[1]); db.SaveChanges();
    Is(db.Books.Where(b => b.Pages == 100).ExecuteUpdate(s => s.SetProperty(b => b.Pages, b => b.Pages + 1)), 6);
    Is(db.Books.Where(b => b.Author.Name == "a6").ExecuteDelete(), 2);
    db.Remove(db.Authors.Single(a => a.Name == "a3")); db.SaveChanges();
    Is((db.Books.Count(), db.Authors.Single(a => a.Name == "seven").Extra.N), (6, 70));
});
Step("ef_many_rows", () =>
{
    using var db = new Shop();
    db.Tags.AddRange(Enumerable.Range(0, 1500).Select(i => new Tag { Name = $"many{i}" })); Is(db.SaveChanges(), 1500);
    Is(db.Tags.Where(t => t.Name.StartsWith("many")).ExecuteDelete(), 1500);
});
Step("ef_errors", () =>
{
    string Code(Action<Shop> f) { using var db = new Shop(); f(db); try { db.SaveChanges(); return "none"; } catch (DbUpdateException e) { return ((PostgresException)e.InnerException).SqlState; } }
    Is(Code(db => db.Add(new Author { Name = "a1", Born = new DateOnly(1990, 1, 1) })), "23505");
    Is(Code(db => db.Add(new Book { Title = "x", AuthorId = 99999 })), "23503");
    Is(Code(db => db.Add(new Tag { Name = null })), "23502");
});
Step("ef_transactions", () =>
{
    using var db = new Shop();
    using (var t = db.Database.BeginTransaction()) { db.Add(new Tag { Name = "gone" }); db.SaveChanges(); t.Rollback(); }
    db.ChangeTracker.Clear();
    using (var t = db.Database.BeginTransaction(System.Data.IsolationLevel.RepeatableRead))
    {
        db.Add(new Tag { Name = "stays" }); db.SaveChanges(); t.CreateSavepoint("s");
        db.Add(new Tag { Name = "goes" }); db.SaveChanges(); t.RollbackToSavepoint("s"); t.Commit();
    }
    db.ChangeTracker.Clear();
    Is((db.Tags.Any(x => x.Name == "gone"), db.Tags.Any(x => x.Name == "stays"), db.Tags.Any(x => x.Name == "goes")), (false, true, false));
});
Step("ef_two_change_one_row", () =>
{
    using var one = new Shop(); using var two = new Shop();
    var a = one.Authors.Single(x => x.Name == "a1"); var b = two.Authors.Single(x => x.Name == "a1");
    a.Level = Level.High; a.Version++; one.SaveChanges();
    b.Level = Level.Low; b.Version++;
    try { two.SaveChanges(); throw new Exception("no error"); } catch (DbUpdateConcurrencyException) { }
});
Step("ef_own_sql", () =>
{
    using var db = new Shop(); var n = "a1";
    Is(db.Authors.FromSql($"SELECT * FROM authors WHERE name = {n} FOR UPDATE").AsEnumerable().Single().Name, "a1");
    Is(db.Database.SqlQuery<int>($"SELECT count(*)::int AS \"Value\" FROM books").Single(), 6);
    Is(db.Database.ExecuteSql($"UPDATE tags SET name = 'u' || name WHERE name = {"t0"}"), 1);
});
Step("ef_schema_changes", () =>
{
    using var db = new Shop(); var make = db.GetService<IMigrationsSqlGenerator>();
    var m = new MigrationBuilder(db.Database.ProviderName);
    m.AddColumn<string>("colour", "tags", type: "character varying(10)", nullable: false, defaultValue: "red");
    m.AddColumn<int>("by", "tags", type: "integer", nullable: true);
    m.AddForeignKey("fk_by", "tags", "by", "authors", principalColumn: "Id", onDelete: ReferentialAction.SetNull);
    m.CreateIndex("ix_by", "tags", "by");
    m.AlterColumn<string>("colour", "tags", type: "text", nullable: true, oldClrType: typeof(string), oldType: "character varying(10)");
    m.RenameColumn("colour", "tags", "color");
    m.AddUniqueConstraint("two", "tags", ["name", "color"]); m.DropUniqueConstraint("two", "tags");
    m.AddCheckConstraint("ck", "tags", "length(name) < 100"); m.DropCheckConstraint("ck", "tags");
    m.RenameIndex("ix_by", "ix_by2", "tags"); m.DropIndex("ix_by2", "tags");
    m.DropForeignKey("fk_by", "tags"); m.DropColumn("by", "tags"); m.DropColumn("color", "tags");
    m.CreateTable("extra_t", t => new { id = t.Column<int>(type: "integer", nullable: false), v = t.Column<string>(type: "text", nullable: true) }, constraints: t => t.PrimaryKey("pk_extra", x => x.id));
    m.RenameTable("extra_t", newName: "extra_u"); m.DropTable("extra_u");
    foreach (var c in make.Generate(m.Operations, db.Model)) try { db.Database.ExecuteSqlRaw(c.CommandText); } catch (Exception e) { throw new Exception(c.CommandText + " -> " + e.Message); }
});
Step("ef_migrations_history", () =>
{
    using var db = new Shop(); db.Database.Migrate(); Is(db.Database.GetAppliedMigrations().Single(), "20270101000000_First");
    using var c = source.CreateCommand("SELECT count(*) FROM shelf"); Is((long)c.ExecuteScalar(), 0L);
    db.GetService<IMigrator>().Migrate("0"); Is(db.Database.GetAppliedMigrations().Any(), false);
});
Step("ef_drop_tables", () => { foreach (var t in new[] { "\"BookTag\"", "books", "tags", "authors", "raw" }) Run($"DROP TABLE {t}"); });

Console.WriteLine($"{good} of {all} pass");
return all - good;

enum Level { Low, High }
class Extra { public int N { get; set; } public string Deep { get; set; } }
[Table("authors"), Index(nameof(Name), IsUnique = true)]
class Author
{
    public int Id { get; set; }
    [Column("name"), MaxLength(40), Required] public string Name { get; set; }
    public string Email { get; set; }
    public DateOnly Born { get; set; }
    public Guid Key { get; set; } = Guid.NewGuid();
    public DateTime Made { get; set; }
    public Level Level { get; set; }
    [Column(TypeName = "jsonb")] public Extra Extra { get; set; }
    [ConcurrencyCheck] public int Version { get; set; }
    public List<Book> Books { get; set; } = [];
}
[Table("books"), Index(nameof(AuthorId), nameof(Title), IsUnique = true)]
class Book
{
    public long Id { get; set; }
    [MaxLength(100), Required] public string Title { get; set; }
    [Column(TypeName = "numeric(8,2)")] public decimal Price { get; set; }
    public double? Rating { get; set; }
    public int Pages { get; set; }
    public int AuthorId { get; set; }
    public Author Author { get; set; }
    public List<Tag> Tags { get; set; } = [];
}
[Table("tags")]
class Tag { public int Id { get; set; } [Column("name"), Required] public string Name { get; set; } public List<Book> Books { get; set; } = []; }

class Shop : DbContext
{
    public static NpgsqlDataSource Source;
    public DbSet<Author> Authors => Set<Author>();
    public DbSet<Book> Books => Set<Book>();
    public DbSet<Tag> Tags => Set<Tag>();
    protected override void OnConfiguring(DbContextOptionsBuilder o) => o.UseNpgsql(Source).ConfigureWarnings(w => w.Ignore(RelationalEventId.PendingModelChangesWarning));
    protected override void OnModelCreating(ModelBuilder m) => m.Entity<Author>().Property(a => a.Made).HasDefaultValueSql("now()");
}

[DbContext(typeof(Shop)), Migration("20270101000000_First")]
class First : Migration
{
    protected override void Up(MigrationBuilder m) => m.CreateTable("shelf", t => new { Id = t.Column<int>(type: "integer", nullable: false).Annotation("Npgsql:ValueGenerationStrategy", Npgsql.EntityFrameworkCore.PostgreSQL.Metadata.NpgsqlValueGenerationStrategy.IdentityByDefaultColumn), Name = t.Column<string>(type: "character varying(20)", maxLength: 20, nullable: false) }, constraints: t => t.PrimaryKey("PK_shelf", x => x.Id));
    protected override void Down(MigrationBuilder m) => m.DropTable("shelf");
}
