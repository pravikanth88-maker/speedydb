// Hibernate and the PostgreSQL JDBC driver against a PostgreSQL server; PG* variables say which.
import jakarta.persistence.*;
import java.math.BigDecimal;
import java.sql.*;
import java.time.*;
import java.util.*;
import java.util.function.*;
import org.hibernate.*;
import org.hibernate.annotations.*;
import org.hibernate.cfg.Configuration;
import org.hibernate.type.SqlTypes;

public class Hib {
    enum Level { LOW, HIGH }

    @Entity(name = "Author") @jakarta.persistence.Table(name = "authors")
    public static class Author {
        @Id @GeneratedValue(strategy = GenerationType.IDENTITY) Integer id;
        @Column(length = 40, nullable = false, unique = true) String name;
        String email;
        LocalDate born;
        UUID key = UUID.randomUUID();
        Instant made = Instant.parse("2026-05-01T12:00:00Z");
        LocalDateTime seen;
        @Enumerated(EnumType.STRING) Level level = Level.LOW;
        @JdbcTypeCode(SqlTypes.JSON) Map<String, Object> extra;
        byte[] photo;
        boolean active = true;
        @jakarta.persistence.Version int version;
        @OneToMany(mappedBy = "author", cascade = jakarta.persistence.CascadeType.ALL, orphanRemoval = true) @OrderBy("title") List<Book> books = new ArrayList<>();
        Author() {}
        Author(String n) { name = n; }
        Book add(Book b) { b.author = this; books.add(b); return b; }
    }

    @Entity(name = "Book") @jakarta.persistence.Table(name = "books", uniqueConstraints = @UniqueConstraint(name = "one_title", columnNames = {"author_id", "title"}), indexes = @jakarta.persistence.Index(name = "by_pages", columnList = "pages"))
    public static class Book {
        @Id @GeneratedValue(strategy = GenerationType.SEQUENCE) Long id;
        @Column(length = 100, nullable = false) String title;
        @Column(precision = 8, scale = 2) BigDecimal price;
        Double rating;
        int pages;
        @ManyToOne(fetch = FetchType.LAZY, optional = false) Author author;
        @ManyToMany Set<Tag> tags = new HashSet<>();
        Book() {}
        Book(String t, String p, Double r, int n) { title = t; price = new BigDecimal(p); rating = r; pages = n; }
    }

    @Entity(name = "Tag") @jakarta.persistence.Table(name = "tags")
    public static class Tag {
        @Id @GeneratedValue(strategy = GenerationType.SEQUENCE) Long id;
        @Column(nullable = false) String name;
        Tag() {}
        Tag(String n) { name = n; }
    }

    interface Body { void run() throws Exception; }
    static int all, good;
    static SessionFactory f;
    static String url = "jdbc:postgresql://" + System.getenv("PGHOST") + ":" + System.getenv("PGPORT") + "/" + System.getenv("PGDATABASE");

    static void step(String name, Body b) {
        all++;
        try { b.run(); good++; System.out.println("  ok   " + name); }
        catch (Throwable e) {
            int line = Arrays.stream(e.getStackTrace()).filter(x -> x.getFileName() != null && x.getFileName().equals("Hib.java")).mapToInt(StackTraceElement::getLineNumber).findFirst().orElse(0);
            Throwable c = e; while (c.getCause() != null) c = c.getCause();
            System.out.println("  FAIL " + name + " line " + line + " " + c.getClass().getSimpleName() + " " + String.valueOf(c.getMessage()).replaceAll("\\s+", " ") + (c == e ? "" : " | " + String.valueOf(e.getMessage()).replaceAll("\\s+", " ")));
        }
    }
    static void is(Object got, Object want) { if (!Objects.equals(got, want)) throw new AssertionError("got " + got + ", want " + want); }
    static void in(Consumer<Session> w) { f.inTransaction(w); }
    static <T> T from(Function<Session, T> w) { return f.fromTransaction(w); }
    static long count(String q) { return from(s -> s.createSelectionQuery(q, Long.class).getSingleResult()); }
    static java.sql.Connection open() throws SQLException { return DriverManager.getConnection(url, System.getenv("PGUSER"), System.getenv("PGPASSWORD")); }

    static Configuration conf(String how) {
        Configuration c = new Configuration().addAnnotatedClass(Author.class).addAnnotatedClass(Book.class).addAnnotatedClass(Tag.class);
        c.setProperty("hibernate.connection.url", url).setProperty("hibernate.connection.username", System.getenv("PGUSER")).setProperty("hibernate.connection.password", System.getenv("PGPASSWORD"));
        c.setProperty("hibernate.hbm2ddl.auto", how).setProperty("hibernate.hbm2ddl.halt_on_error", "true").setProperty("hibernate.jdbc.batch_size", "50").setProperty("hibernate.type.json_format_mapper", Json.class.getName());
        return c;
    }

    /** JSON of one flat object of numbers and texts: no JSON library is needed for this test. */
    public static class Json implements org.hibernate.type.format.FormatMapper {
        public <T> T fromString(CharSequence s, org.hibernate.type.descriptor.java.JavaType<T> t, org.hibernate.type.descriptor.WrapperOptions o) {
            Map<String, Object> m = new TreeMap<>();
            for (String p : s.toString().replaceAll("[{}\\s]", "").split(",")) { String[] k = p.split(":"); m.put(k[0].replace("\"", ""), k[1].startsWith("\"") ? k[1].replace("\"", "") : (Object) Integer.valueOf(k[1])); }
            @SuppressWarnings("unchecked") T r = (T) m; return r;
        }
        public <T> String toString(T v, org.hibernate.type.descriptor.java.JavaType<T> t, org.hibernate.type.descriptor.WrapperOptions o) {
            StringJoiner j = new StringJoiner(",", "{", "}");
            ((Map<?, ?>) v).forEach((k, x) -> j.add("\"" + k + "\":" + (x instanceof String ? "\"" + x + "\"" : x))); return j.toString();
        }
    }

    public static void main(String[] a) throws Exception {
        java.util.logging.Logger.getLogger("").setLevel(java.util.logging.Level.OFF);
        step("jdbc_types", () -> { try (var c = open(); var s = c.createStatement()) {
            s.execute("CREATE TABLE raw (id INT PRIMARY KEY, n NUMERIC(12,3), t TEXT, y BYTEA, d DATE, z TIMESTAMPTZ, b BOOLEAN, x DOUBLE PRECISION, l BIGINT)");
            for (int i = 0; i < 12; i++) try (var p = c.prepareStatement("INSERT INTO raw VALUES (?,?,?,?,?,?,?,?,?)")) { // (from the 5th on, prepared on the server and binary)
                p.setInt(1, i); p.setBigDecimal(2, new BigDecimal("1234.5" + i)); p.setString(3, "t" + i); p.setBytes(4, new byte[] {0, (byte) 255, (byte) i}); p.setObject(5, LocalDate.of(1999, 12, 31)); p.setObject(6, OffsetDateTime.parse("2026-05-01T12:00:00Z")); p.setBoolean(7, i % 2 == 0); p.setDouble(8, i / 4.0); p.setLong(9, 1L << 40); is(p.executeUpdate(), 1); }
            try (var p = c.prepareStatement("SELECT * FROM raw WHERE id = ?")) { for (int i = 0; i < 12; i++) { p.setInt(1, i); var r = p.executeQuery(); is(r.next(), true);
                is(r.getBigDecimal(2).compareTo(new BigDecimal("1234.5" + i)), 0); is(r.getBytes(4)[2], (byte) i); is(r.getObject(5, LocalDate.class), LocalDate.of(1999, 12, 31)); is(r.getObject(6, OffsetDateTime.class).toInstant(), Instant.parse("2026-05-01T12:00:00Z")); is(r.getBoolean(7), i % 2 == 0); is(r.getDouble(8), i / 4.0); is(r.getLong(9), 1L << 40); } }
        } });
        step("jdbc_batch_keys_cursor", () -> { try (var c = open(); var s = c.createStatement()) {
            s.execute("CREATE TABLE made (id SERIAL PRIMARY KEY, v INT)");
            try (var p = c.prepareStatement("INSERT INTO made (v) VALUES (?)", Statement.RETURN_GENERATED_KEYS)) { for (int i = 0; i < 300; i++) { p.setInt(1, i); p.addBatch(); } is(p.executeBatch().length, 300); var k = p.getGeneratedKeys(); int n = 0; while (k.next()) n++; is(n, 300); }
            c.setAutoCommit(false); s.setFetchSize(50); var r = s.executeQuery("SELECT * FROM made ORDER BY id"); int n = 0; while (r.next()) n++; is(n, 300);
            Savepoint p = c.setSavepoint("one"); s.executeUpdate("DELETE FROM made"); c.rollback(p); c.commit();
            try (var q = c.prepareStatement("SELECT count(*) FROM made WHERE v = ANY(?)")) { q.setArray(1, c.createArrayOf("integer", new Integer[] {1, 2, 999})); var x = q.executeQuery(); x.next(); is(x.getInt(1), 2); }
        } });
        step("jdbc_metadata", () -> { try (var c = open()) { var m = c.getMetaData();
            var r = m.getColumns(null, "public", "raw", "%"); var names = new ArrayList<String>(); while (r.next()) names.add(r.getString("COLUMN_NAME") + ":" + r.getString("TYPE_NAME") + ":" + r.getInt("COLUMN_SIZE")); is(names.subList(0, 3), List.of("id:int4:10", "n:numeric:12", "t:text:2147483647"));
            r = m.getPrimaryKeys(null, "public", "raw"); r.next(); is(r.getString("COLUMN_NAME"), "id"); r = m.getTables(null, "public", "ra%", new String[] {"TABLE"}); r.next(); is(r.getString("TABLE_NAME"), "raw");
        } });
        step("make_the_schema", () -> f = conf("create").buildSessionFactory());
        if (f == null) { System.out.println(good + " of " + all + " pass"); System.exit(1); }
        step("add", () -> { in(s -> {
            var tags = new ArrayList<Tag>(); for (int i = 0; i < 3; i++) { var t = new Tag("t" + i); s.persist(t); tags.add(t); }
            for (int i = 0; i < 8; i++) { var x = new Author("a" + i); x.email = i == 0 ? null : "a" + i + "@x.org"; x.born = LocalDate.of(1980, 1, i + 1); x.extra = Map.of("n", i, "deep", "y"); x.photo = new byte[] {0, (byte) i}; x.seen = LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678000000);
                for (int k = 0; k < i % 4; k++) x.add(new Book("b" + k, i + ".50", k == 0 ? null : k / 3.0, 100 * (k + 1))).tags.addAll(tags.subList(0, k + 1)); s.persist(x); } });
            is(count("select count(*) from Author"), 8L); is(count("select count(*) from Book"), 12L); });
        step("read_back", () -> { var x = from(s -> s.createSelectionQuery("from Author where name = :n", Author.class).setParameter("n", "a3").getSingleResult());
            is(List.of(x.born, x.made, x.seen, x.level, x.extra.get("n"), x.photo[1], x.active), List.of(LocalDate.of(1980, 1, 4), Instant.parse("2026-05-01T12:00:00Z"), LocalDateTime.of(2026, 1, 2, 3, 4, 5, 678000000), Level.LOW, 3, (byte) 3, true));
            is(from(s -> s.createSelectionQuery("from Author where key = :k", Author.class).setParameter("k", x.key).getSingleResult().id), x.id); });
        step("questions", () -> {
            is(from(s -> s.createSelectionQuery("select name from Author order by id desc", String.class).setFirstResult(2).setMaxResults(2).getResultList()), List.of("a5", "a4"));
            Object[] g = from(s -> s.createSelectionQuery("select a.name, count(b), sum(b.price) from Author a join a.books b group by a.name having count(b) > 1 order by sum(b.price) desc, a.name", Object[].class).setMaxResults(1).getSingleResult());
            is(List.of(g[0], g[1]), List.of("a7", 3L)); is(((BigDecimal) g[2]).compareTo(new BigDecimal("22.5")), 0);
            is(count("select count(*) from Author where name in ('a1', 'a2') or lower(email) like '%7@x.org'"), 3L);
            is(count("select count(*) from Author a where exists (select 1 from Book b where b.author = a)"), 6L);
            is(count("select count(*) from Author a where size(a.books) = 3"), 2L);
            is(count("select count(*) from Author where year(born) = 1980 and born >= local_date - 50 year"), 8L);
            is(from(s -> s.createSelectionQuery("select a.name, (select max(b.pages) from Book b where b.author = a) from Author a order by a.id", Object[].class).getResultList()).get(3)[1], 300);
            is(from(s -> s.createSelectionQuery("select rank() over (partition by b.author.id order by b.pages desc) from Book b", Long.class).getResultList()).stream().filter(x -> x == 1).count(), 6L);
            is(from(s -> s.createSelectionQuery("select coalesce(email, '-') || cast(id as string) from Author where email is null", String.class).getSingleResult()).startsWith("-"), true);
            is(from(s -> { var b = s.getCriteriaBuilder(); var q = b.createQuery(Author.class); var r = q.from(Author.class); q.where(b.and(b.like(r.get("name"), "a%"), b.greaterThan(r.get("id"), 0), r.get("level").in(Level.LOW, Level.HIGH))); return s.createQuery(q).getResultList().size(); }), 8); });
        step("relations", () -> {
            is(from(s -> s.createSelectionQuery("select distinct a from Author a left join fetch a.books b left join fetch b.tags order by a.id", Author.class).getResultList()).stream().flatMap(x -> x.books.stream().distinct()).mapToInt(b -> b.tags.size()).sum(), 20);
            is(from(s -> s.createSelectionQuery("from Author", Author.class).getResultList().stream().mapToInt(x -> x.books.size()).sum()), 12);
            is(count("select count(distinct t) from Book b join b.tags t where b.author.name = 'a3'"), 3L); });
        step("change_and_delete", () -> {
            in(s -> { var x = s.createSelectionQuery("from Author where name = 'a7'", Author.class).getSingleResult(); x.name = "seven"; x.extra = Map.of("n", 70); x.books.get(0).price = new BigDecimal("9.99"); x.books.remove(1); });
            is(from(s -> s.createMutationQuery("update Book set pages = pages + 1 where pages = 100").executeUpdate()), 6);
            in(s -> s.remove(s.createSelectionQuery("from Author where name = 'a3'", Author.class).getSingleResult()));
            is(count("select count(*) from Book"), 8L); is(from(s -> s.createSelectionQuery("from Author where name = 'seven'", Author.class).getSingleResult()).version, 1); });
        step("many_rows", () -> { in(s -> { for (int i = 0; i < 1000; i++) s.persist(new Tag("many" + i)); }); is(from(s -> s.createMutationQuery("delete from Tag where name like 'many%'").executeUpdate()), 1000); });
        step("errors", () -> {
            try { in(s -> s.persist(new Author("a1"))); throw new AssertionError("no error"); } catch (org.hibernate.exception.ConstraintViolationException e) { is(e.getSQLState(), "23505"); is(e.getConstraintName() != null, true); }
            try { in(s -> s.createNativeMutationQuery("insert into books (id, title, pages, author_id) values (99999, 'x', 1, 99999)").executeUpdate()); throw new AssertionError("no error"); } catch (org.hibernate.exception.ConstraintViolationException e) { is(e.getSQLState(), "23503"); } });
        step("locks_and_versions", () -> {
            in(s -> { var x = s.createSelectionQuery("from Author where name = 'a1'", Author.class).setLockMode(LockModeType.PESSIMISTIC_WRITE).getSingleResult(); x.level = Level.HIGH; });
            in(s -> s.createSelectionQuery("from Author a where a.name = 'a1'", Author.class).setLockMode(LockModeType.PESSIMISTIC_READ).getSingleResult());
            in(s -> is(s.createSelectionQuery("from Tag order by id", Tag.class).setMaxResults(1).setHibernateLockMode(LockMode.UPGRADE_SKIPLOCKED).getResultList().size(), 1));
            var old = from(s -> s.createSelectionQuery("from Author where name = 'a2'", Author.class).getSingleResult());
            in(s -> s.find(Author.class, old.id).active = false); old.email = "late";
            try { in(s -> s.merge(old)); throw new AssertionError("no error"); } catch (OptimisticLockException | StaleObjectStateException e) { } });
        step("insert_or_change", () -> { in(s -> s.createMutationQuery("insert into Author (name, active, version, level) values ('a1', true, 0, LOW) on conflict (name) do update set email = 'again'").executeUpdate()); is(count("select count(*) from Author where email = 'again'"), 1L); });
        step("validate_the_schema", () -> conf("validate").buildSessionFactory().close());
        step("update_the_schema", () -> { try (var c = open(); var s = c.createStatement()) { s.execute("DROP TABLE books_tags"); s.execute("ALTER TABLE authors DROP COLUMN photo"); s.execute("DROP INDEX by_pages"); } conf("update").buildSessionFactory().close(); conf("validate").buildSessionFactory().close(); is(count("select count(*) from Author where photo is null"), 7L); });
        step("drop_the_schema", () -> { f.close(); conf("create-drop").buildSessionFactory().close(); try (var c = open(); var s = c.createStatement()) { s.execute("DROP TABLE raw, made"); var r = c.getMetaData().getTables(null, "public", "%", new String[] {"TABLE"}); is(r.next(), false); } });
        System.out.println(good + " of " + all + " pass");
        System.exit(good == all ? 0 : 1);
    }
}
