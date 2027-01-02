import java.sql.*; import java.util.*;
public class Meta {
  static void show(String what, ResultSet r, String... cols) throws Exception {
    StringBuilder b = new StringBuilder(what + ":");
    while (r.next()) { b.append(" ["); for (String c : cols) b.append(r.getString(c)).append(' '); b.append("]"); }
    System.out.println(b);
  }
  static int bad = 0;
  interface Run { void go() throws Exception; }
  static void t(String n, Run r) { try { r.go(); } catch (Exception e) { bad++; System.out.println("FAIL " + n + ": " + e); } }
  public static void main(String[] a) throws Exception {
    Properties p = new Properties(); p.setProperty("user", "admin"); p.setProperty("password", System.getenv("PGPASSWORD"));
    Connection c = DriverManager.getConnection("jdbc:postgresql://127.0.0.1:" + a[0] + "/speedydb", p);
    Statement s = c.createStatement();
    s.execute("CREATE TABLE author (id BIGSERIAL PRIMARY KEY, name VARCHAR(40) NOT NULL, data JSONB, u UUID, CONSTRAINT author_name UNIQUE (name))");
    s.execute("CREATE TABLE book (id INT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, author_id BIGINT NOT NULL REFERENCES author(id) ON DELETE CASCADE, title TEXT DEFAULT 'none', price NUMERIC(10,2) CHECK (price > 0), at TIMESTAMP)");
    s.execute("CREATE INDEX book_at ON book (at, title)");
    DatabaseMetaData m = c.getMetaData();
    t("tables", () -> show("tables", m.getTables(null, "public", "%", new String[]{"TABLE"}), "TABLE_NAME", "TABLE_TYPE"));
    t("columns", () -> show("columns", m.getColumns(null, "public", "%", null), "TABLE_NAME", "COLUMN_NAME", "TYPE_NAME", "COLUMN_SIZE", "DECIMAL_DIGITS", "NULLABLE", "COLUMN_DEF", "IS_AUTOINCREMENT"));
    t("keys", () -> show("primary", m.getPrimaryKeys(null, "public", "author"), "COLUMN_NAME", "KEY_SEQ", "PK_NAME"));
    t("indexes", () -> show("indexes", m.getIndexInfo(null, "public", "book", false, true), "INDEX_NAME", "NON_UNIQUE", "ORDINAL_POSITION", "COLUMN_NAME"));
    t("imported", () -> show("imported", m.getImportedKeys(null, "public", "book"), "PKTABLE_NAME", "PKCOLUMN_NAME", "FKCOLUMN_NAME", "KEY_SEQ", "DELETE_RULE", "FK_NAME"));
    t("exported", () -> show("exported", m.getExportedKeys(null, "public", "author"), "FKTABLE_NAME"));
    t("sequences", () -> show("sequences", m.getTables(null, "public", "%", new String[]{"SEQUENCE"}), "TABLE_NAME"));
    t("info", () -> show("info", s.executeQuery("select * from information_schema.sequences"), "sequence_name", "start_value", "increment"));
    t("info2", () -> show("info2", s.executeQuery("SELECT tc.constraint_name, tc.constraint_type, kcu.column_name FROM information_schema.table_constraints tc JOIN information_schema.key_column_usage kcu ON tc.constraint_name = kcu.constraint_name WHERE tc.table_name = 'book' ORDER BY 1"), "constraint_name", "constraint_type", "column_name"));
    t("generated", () -> {
      PreparedStatement i = c.prepareStatement("INSERT INTO author (name, data, u) VALUES (?, ?::jsonb, ?)", Statement.RETURN_GENERATED_KEYS);
      i.setString(1, "Ann"); i.setString(2, "{\"a\": [1, 2]}"); i.setObject(3, UUID.fromString("12345678-1234-1234-1234-123456789abc")); i.executeUpdate();
      ResultSet r = i.getGeneratedKeys(); r.next(); System.out.println("generated: " + r.getLong(1));
    });
    t("batch", () -> {
      c.setAutoCommit(false);
      PreparedStatement i = c.prepareStatement("INSERT INTO book (author_id, title, price, at) VALUES (?, ?, ?, ?)");
      for (int k = 0; k < 20; k++) { i.setLong(1, 1); i.setString(2, k % 3 == 0 ? null : "t" + k); i.setBigDecimal(3, new java.math.BigDecimal(k + ".50")); i.setTimestamp(4, new Timestamp(1700000000000L + k)); i.addBatch(); }
      System.out.println("batch: " + Arrays.toString(i.executeBatch()));
      Savepoint sp = c.setSavepoint("x"); s.executeUpdate("DELETE FROM book"); c.rollback(sp); c.commit(); c.setAutoCommit(true);
    });
    t("read", () -> { // more than 5 runs: binary answers
      PreparedStatement q = c.prepareStatement("SELECT b.id, b.price, b.at, a.u, a.data, array_agg(b.title) OVER () FROM book b JOIN author a ON a.id = b.author_id WHERE b.id = ? AND b.price > ?");
      for (int k = 1; k < 9; k++) { q.setInt(1, k); q.setBigDecimal(2, new java.math.BigDecimal("0.1")); ResultSet r = q.executeQuery(); r.next();
        if (r.getInt(1) != k || !r.getBigDecimal(2).toString().equals((k - 1) + ".50")) throw new Exception("wrong " + r.getInt(1) + " " + r.getBigDecimal(2));
        if (k == 8) System.out.println("read: " + r.getTimestamp(3) + " " + r.getObject(4) + " " + r.getObject(5) + " " + r.getArray(6)); }
    });
    t("errors", () -> { for (String q : new String[]{"INSERT INTO author (name) VALUES ('Ann')", "INSERT INTO book (author_id, price) VALUES (77, 1)", "INSERT INTO author (name) VALUES (NULL)", "INSERT INTO author (name) VALUES (repeat('x', 41))", "INSERT INTO book (author_id, price) VALUES (1, -1)", "SELECT * FROM nothing", "SELEC 1", "SELECT nothing FROM book"})
      try { s.execute(q); System.out.println("no error: " + q); bad++; } catch (SQLException e) { System.out.println("error " + e.getSQLState() + " " + e.getMessage().replace('\n', ' ')); } });
    System.out.println(bad == 0 ? "ALL FINE" : bad + " FAILED"); c.close();
  }
}
