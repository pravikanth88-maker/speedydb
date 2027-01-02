"""TPC-C-like load: five kinds of transaction, on SpeedyDB or PostgreSQL, the same SQL.

python scripts/apptables/tpcc.py --dsn "host=127.0.0.1 port=5433 user=x password=..." --warehouses 2 --clients 1,4,16 --seconds 20

"Like": the tables, the mix (45 New-Order, 43 Payment, 4 each of the rest) and TPC-C's own
consistency rules 1 to 4 and 6 are kept; tables are smaller (see SIZES), there is no think time and
the results are not TPC-C results. Only New-Orders count for the rate. Tables are made anew:
the script refuses a database that has them already unless --again is given.
"""

import argparse
import collections
import random
import threading
import time

import psycopg

DISTRICTS, CUSTOMERS, ITEMS, ORDERS = SIZES = 10, 300, 10_000, 300
TABLES = "order_line new_order orders history stock item customer district warehouse".split()
SCHEMA = """
CREATE TABLE warehouse (w_id INT PRIMARY KEY, w_name TEXT, w_tax NUMERIC(4,4), w_ytd NUMERIC(12,2) NOT NULL);
CREATE TABLE district (d_w_id INT REFERENCES warehouse (w_id), d_id INT, d_tax NUMERIC(4,4), d_ytd NUMERIC(12,2) NOT NULL, d_next_o_id INT NOT NULL, PRIMARY KEY (d_w_id, d_id));
CREATE TABLE customer (c_w_id INT, c_d_id INT, c_id INT, c_last TEXT, c_discount NUMERIC(4,4), c_balance NUMERIC(12,2) NOT NULL, c_ytd NUMERIC(12,2) NOT NULL, c_payments INT NOT NULL, c_data TEXT, PRIMARY KEY (c_w_id, c_d_id, c_id), FOREIGN KEY (c_w_id, c_d_id) REFERENCES district (d_w_id, d_id));
CREATE INDEX customer_last ON customer (c_w_id, c_d_id, c_last);
CREATE TABLE history (h_c_w_id INT, h_c_d_id INT, h_c_id INT, h_date TIMESTAMP, h_amount NUMERIC(6,2));
CREATE TABLE item (i_id INT PRIMARY KEY, i_name TEXT, i_price NUMERIC(5,2));
CREATE TABLE stock (s_w_id INT REFERENCES warehouse (w_id), s_i_id INT REFERENCES item (i_id), s_quantity INT NOT NULL, s_ytd INT NOT NULL, s_order_cnt INT NOT NULL, PRIMARY KEY (s_w_id, s_i_id));
CREATE TABLE orders (o_w_id INT, o_d_id INT, o_id INT, o_c_id INT, o_entry TIMESTAMP, o_carrier INT, o_ol_cnt INT NOT NULL, PRIMARY KEY (o_w_id, o_d_id, o_id), FOREIGN KEY (o_w_id, o_d_id, o_c_id) REFERENCES customer (c_w_id, c_d_id, c_id));
CREATE INDEX orders_customer ON orders (o_w_id, o_d_id, o_c_id, o_id);
CREATE TABLE new_order (no_w_id INT, no_d_id INT, no_o_id INT, PRIMARY KEY (no_w_id, no_d_id, no_o_id));
CREATE TABLE order_line (ol_w_id INT, ol_d_id INT, ol_o_id INT, ol_number INT, ol_i_id INT, ol_delivery TIMESTAMP, ol_quantity INT, ol_amount NUMERIC(8,2), PRIMARY KEY (ol_w_id, ol_d_id, ol_o_id, ol_number), FOREIGN KEY (ol_w_id, ol_d_id, ol_o_id) REFERENCES orders (o_w_id, o_d_id, o_id));
"""
AGAIN = (psycopg.errors.SerializationFailure, psycopg.errors.DeadlockDetected)
NAMES = [a + b for a in ("BAR", "OUGHT", "ABLE", "PRI", "PRES") for b in ("ESE", "ANTI", "CALLY", "ATION", "EING")]


def load(c, warehouses, again):
    if again:
        for t in TABLES:
            c.execute(f"DROP TABLE IF EXISTS {t}")
    for q in SCHEMA.strip().split(";\n"):
        c.execute(q.rstrip(";"))
    r = random.Random(1)

    def put(t, rows, step=500):
        rows = list(rows)
        for i in range(0, len(rows), step):
            part = rows[i : i + step]
            one = "(" + ",".join(["%s"] * len(part[0])) + ")"
            c.execute(f"INSERT INTO {t} VALUES " + ",".join([one] * len(part)), [v for x in part for v in x], prepare=False)

    now = "2026-01-01 00:00:00"
    put("item", ((i, f"item {i}", round(r.uniform(1, 100), 2)) for i in range(1, ITEMS + 1)))
    for w in range(1, warehouses + 1):
        with c.transaction():
            put("warehouse", [(w, f"w{w}", 0.1, 30000 * DISTRICTS)])
            put("stock", ((w, i, r.randint(10, 100), 0, 0) for i in range(1, ITEMS + 1)))
            for d in range(1, DISTRICTS + 1):
                put("district", [(w, d, 0.05, 30000, ORDERS + 1)])
                put("customer", ((w, d, k, NAMES[k % len(NAMES)], 0.1, -10, 10, 1, "x" * 300) for k in range(1, CUSTOMERS + 1)))
                put("history", ((w, d, k, now, 10) for k in range(1, CUSTOMERS + 1)))
                orders = [(w, d, o, r.randint(1, CUSTOMERS), now, 1 if o <= ORDERS * 7 // 10 else None, r.randint(5, 15)) for o in range(1, ORDERS + 1)]
                put("orders", orders)
                put("new_order", ((w, d, o[2]) for o in orders if o[5] is None))
                put("order_line", ((w, d, o[2], n, r.randint(1, ITEMS), now if o[5] else None, 5, 0 if o[5] else 9.99) for o in orders for n in range(1, o[6] + 1)))


def customer(c, r, w, d):
    """40% by number, 60% by last name (the middle one), as TPC-C has it."""
    if r.random() < 0.4:
        return r.randint(1, CUSTOMERS)
    ids = c.execute("SELECT c_id FROM customer WHERE c_w_id = %s AND c_d_id = %s AND c_last = %s ORDER BY c_id", (w, d, r.choice(NAMES))).fetchall()
    return ids[len(ids) // 2][0]


def new_order(c, r, w, all_):
    d, k = r.randint(1, DISTRICTS), r.randint(1, CUSTOMERS)
    items = sorted(r.sample(range(1, ITEMS + 1), r.randint(5, 15)))
    wrong = r.random() < 0.01  # (1% name an item that does not exist, and are rolled back)
    c.execute("SELECT w_tax, c_discount FROM warehouse, customer WHERE w_id = %s AND c_w_id = w_id AND c_d_id = %s AND c_id = %s", (w, d, k)).fetchone()
    (o,) = c.execute("UPDATE district SET d_next_o_id = d_next_o_id + 1 WHERE d_w_id = %s AND d_id = %s RETURNING d_next_o_id - 1", (w, d)).fetchone()
    c.execute("INSERT INTO orders VALUES (%s, %s, %s, %s, %s, NULL, %s)", (w, d, o, k, "2026-01-02 00:00:00", len(items)))
    c.execute("INSERT INTO new_order VALUES (%s, %s, %s)", (w, d, o))
    for n, i in enumerate(items, 1):
        if wrong and n == len(items):
            i = ITEMS + 1
        price = c.execute("SELECT i_price FROM item WHERE i_id = %s", (i,)).fetchone()
        if price is None:
            raise psycopg.Rollback()
        q = r.randint(1, 10)
        s = w if r.random() > 0.01 else r.randint(1, all_)
        c.execute("UPDATE stock SET s_quantity = CASE WHEN s_quantity >= %s THEN s_quantity - %s ELSE s_quantity - %s + 91 END, s_ytd = s_ytd + %s, s_order_cnt = s_order_cnt + 1 WHERE s_w_id = %s AND s_i_id = %s", (q + 10, q, q, q, s, i))
        c.execute("INSERT INTO order_line VALUES (%s, %s, %s, %s, %s, NULL, %s, %s)", (w, d, o, n, i, q, price[0] * q))


def payment(c, r, w, _):
    d, amount = r.randint(1, DISTRICTS), r.randint(100, 500000) / 100
    c.execute("UPDATE warehouse SET w_ytd = w_ytd + %s WHERE w_id = %s", (amount, w))
    c.execute("UPDATE district SET d_ytd = d_ytd + %s WHERE d_w_id = %s AND d_id = %s", (amount, w, d))
    k = customer(c, r, w, d)
    c.execute("UPDATE customer SET c_balance = c_balance - %s, c_ytd = c_ytd + %s, c_payments = c_payments + 1 WHERE c_w_id = %s AND c_d_id = %s AND c_id = %s", (amount, amount, w, d, k))
    c.execute("INSERT INTO history VALUES (%s, %s, %s, %s, %s)", (w, d, k, "2026-01-02 00:00:00", amount))


def order_status(c, r, w, _):
    d = r.randint(1, DISTRICTS)
    k = customer(c, r, w, d)
    c.execute("SELECT c_balance FROM customer WHERE c_w_id = %s AND c_d_id = %s AND c_id = %s", (w, d, k)).fetchone()
    o = c.execute("SELECT o_id, o_ol_cnt FROM orders WHERE o_w_id = %s AND o_d_id = %s AND o_c_id = %s ORDER BY o_id DESC LIMIT 1", (w, d, k)).fetchone()
    if o:
        lines = c.execute("SELECT ol_i_id, ol_quantity, ol_amount FROM order_line WHERE ol_w_id = %s AND ol_d_id = %s AND ol_o_id = %s", (w, d, o[0])).fetchall()
        assert len(lines) == o[1], f"order {o[0]} has {len(lines)} of {o[1]} lines"


def delivery(c, r, w, _):
    for d in range(1, DISTRICTS + 1):
        o = c.execute("SELECT no_o_id FROM new_order WHERE no_w_id = %s AND no_d_id = %s ORDER BY no_o_id LIMIT 1 FOR UPDATE", (w, d)).fetchone()
        if o is None:
            continue
        c.execute("DELETE FROM new_order WHERE no_w_id = %s AND no_d_id = %s AND no_o_id = %s", (w, d, o[0]))
        (k,) = c.execute("UPDATE orders SET o_carrier = %s WHERE o_w_id = %s AND o_d_id = %s AND o_id = %s RETURNING o_c_id", (r.randint(1, 10), w, d, o[0])).fetchone()
        c.execute("UPDATE order_line SET ol_delivery = %s WHERE ol_w_id = %s AND ol_d_id = %s AND ol_o_id = %s", ("2026-01-02 00:00:00", w, d, o[0]))
        (n,) = c.execute("SELECT sum(ol_amount) FROM order_line WHERE ol_w_id = %s AND ol_d_id = %s AND ol_o_id = %s", (w, d, o[0])).fetchone()
        c.execute("UPDATE customer SET c_balance = c_balance + %s WHERE c_w_id = %s AND c_d_id = %s AND c_id = %s", (n, w, d, k))


def stock_level(c, r, w, _):
    d = r.randint(1, DISTRICTS)
    (o,) = c.execute("SELECT d_next_o_id FROM district WHERE d_w_id = %s AND d_id = %s", (w, d)).fetchone()
    c.execute("SELECT count(DISTINCT s_i_id) FROM order_line, stock WHERE ol_w_id = %s AND ol_d_id = %s AND ol_o_id >= %s AND ol_o_id < %s AND s_w_id = %s AND s_i_id = ol_i_id AND s_quantity < %s", (w, d, o - 20, o, w, r.randint(10, 20))).fetchone()


MIX = [(45, new_order), (43, payment), (4, order_status), (4, delivery), (4, stock_level)]
RULES = {
    "1: warehouse and district totals": "SELECT count(*) FROM warehouse, (SELECT d_w_id, sum(d_ytd) AS s FROM district GROUP BY d_w_id) x WHERE d_w_id = w_id AND s <> w_ytd",
    "2: next order number": "SELECT count(*) FROM district, (SELECT o_w_id, o_d_id, max(o_id) AS m FROM orders GROUP BY o_w_id, o_d_id) x WHERE d_w_id = o_w_id AND d_id = o_d_id AND d_next_o_id - 1 <> m",
    "3: no gaps in new orders": "SELECT count(*) FROM (SELECT max(no_o_id) - min(no_o_id) + 1 AS a, count(*) AS b FROM new_order GROUP BY no_w_id, no_d_id) x WHERE a <> b",
    "4: lines per district": "SELECT count(*) FROM (SELECT o_w_id, o_d_id, sum(o_ol_cnt) AS a FROM orders GROUP BY o_w_id, o_d_id) x, (SELECT ol_w_id, ol_d_id, count(*) AS b FROM order_line GROUP BY ol_w_id, ol_d_id) y WHERE o_w_id = ol_w_id AND o_d_id = ol_d_id AND a <> b",
    "6: lines per order": "SELECT count(*) FROM orders LEFT JOIN (SELECT ol_w_id, ol_d_id, ol_o_id, count(*) AS n FROM order_line GROUP BY ol_w_id, ol_d_id, ol_o_id) x ON ol_w_id = o_w_id AND ol_d_id = o_d_id AND ol_o_id = o_id WHERE n IS DISTINCT FROM o_ol_cnt",
}


def client(o, k, end, out, bad):
    r = random.Random(o.seed * 1000 + k)
    try:
        with psycopg.connect(o.dsn, autocommit=True) as c:
            w = k % o.warehouses + 1
            while time.perf_counter() < end:
                f = r.choices([m[1] for m in MIX], [m[0] for m in MIX])[0]
                t0 = time.perf_counter()
                while True:
                    try:
                        with c.transaction():
                            f(c, r, w, o.warehouses)
                        break
                    except AGAIN:
                        out.append(("again", 0))
                out.append((f.__name__, time.perf_counter() - t0))
    except Exception as e:  # noqa: BLE001
        bad.append(f"{type(e).__name__}: {e}")


def main():
    a = argparse.ArgumentParser()
    a.add_argument("--dsn", required=True)
    a.add_argument("--warehouses", type=int, default=2)
    a.add_argument("--clients", default="1,4,16")
    a.add_argument("--seconds", type=float, default=20)
    a.add_argument("--seed", type=int, default=1)
    a.add_argument("--again", action="store_true", help="drop the tables of an earlier run")
    o = a.parse_args()
    with psycopg.connect(o.dsn, autocommit=True) as c:
        t0 = time.perf_counter()
        load(c, o.warehouses, o.again)
        print(f"loaded {o.warehouses} warehouses in {time.perf_counter() - t0:.1f} s", flush=True)
    failed = False
    for n in map(int, o.clients.split(",")):
        outs, bad = [[] for _ in range(n)], []
        t0 = time.perf_counter()
        ts = [threading.Thread(target=client, args=(o, k, t0 + o.seconds, outs[k], bad)) for k in range(n)]
        [t.start() for t in ts]
        [t.join() for t in ts]
        took = time.perf_counter() - t0
        by = collections.defaultdict(list)
        for f, t in (x for out in outs for x in out):
            by[f].append(t * 1000)
        again = len(by.pop("again", []))
        print(f"{n} clients: {len(by.get('new_order', [])) / took * 60:,.0f} new orders a minute, {sum(map(len, by.values())) / took:,.0f} transactions a second, {again} tried again")
        for f, v in sorted(by.items()):
            v.sort()
            print(f"    {f:13} {len(v):6}   middle {v[len(v) // 2]:8.2f} ms   99% {v[len(v) * 99 // 100]:8.2f} ms")
        with psycopg.connect(o.dsn, autocommit=True) as c:
            for rule, q in RULES.items():
                (wrong,) = c.execute(q).fetchone()
                if wrong:
                    bad.append(f"rule {rule}: wrong in {wrong} places")
        for b in sorted(set(bad))[:5]:
            print("   FAILED", b[:600])
        failed |= bool(bad)
    raise SystemExit(failed)


if __name__ == "__main__":
    main()
