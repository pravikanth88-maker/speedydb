"""SQLAlchemy: a small shop, as a program would write it."""
import datetime as dt
import os
import uuid
from decimal import Decimal as D

import sqlalchemy as sa
from sqlalchemy import orm
from sqlalchemy.dialects.postgresql import ARRAY, JSONB, insert
from sqlalchemy.exc import IntegrityError, NoResultFound

from steps import run, step

e = os.environ
url = sa.URL.create("postgresql+psycopg", e["PGUSER"], e["PGPASSWORD"], e["PGHOST"], int(e["PGPORT"]), e["PGDATABASE"])
engine = sa.create_engine(url)


class Base(orm.DeclarativeBase):
    pass


tags = sa.Table("product_tag", Base.metadata, sa.Column("product_id", sa.ForeignKey("product.id", ondelete="CASCADE"), primary_key=True), sa.Column("tag_id", sa.ForeignKey("tag.id"), primary_key=True))


class Tag(Base):
    __tablename__ = "tag"
    id: orm.Mapped[int] = orm.mapped_column(primary_key=True)
    name: orm.Mapped[str] = orm.mapped_column(sa.String(30), unique=True)


class Customer(Base):
    __tablename__ = "customer"
    id: orm.Mapped[int] = orm.mapped_column(primary_key=True)
    name: orm.Mapped[str] = orm.mapped_column(sa.String(80), index=True)
    email: orm.Mapped[str | None] = orm.mapped_column(unique=True)
    key: orm.Mapped[uuid.UUID] = orm.mapped_column(default=uuid.uuid4)
    born: orm.Mapped[dt.date | None]
    made: orm.Mapped[dt.datetime] = orm.mapped_column(server_default=sa.func.now())
    seen: orm.Mapped[dt.datetime | None] = orm.mapped_column(sa.DateTime(timezone=True))
    active: orm.Mapped[bool] = orm.mapped_column(default=True)
    extra: orm.Mapped[dict | None] = orm.mapped_column(JSONB)
    orders: orm.Mapped[list["Order"]] = orm.relationship(back_populates="customer", cascade="all, delete-orphan")


class Product(Base):
    __tablename__ = "product"
    id: orm.Mapped[int] = orm.mapped_column(primary_key=True)
    name: orm.Mapped[str]
    price: orm.Mapped[D] = orm.mapped_column(sa.Numeric(10, 2))
    weight: orm.Mapped[float | None]
    stock: orm.Mapped[int] = orm.mapped_column(sa.BigInteger, server_default="0")
    version: orm.Mapped[int] = orm.mapped_column()
    tags: orm.Mapped[list[Tag]] = orm.relationship(secondary=tags)
    __table_args__ = (sa.CheckConstraint("price >= 0", name="price_not_negative"),)
    __mapper_args__ = {"version_id_col": version}


class Order(Base):
    __tablename__ = "orders"
    id: orm.Mapped[int] = orm.mapped_column(primary_key=True)
    customer_id: orm.Mapped[int] = orm.mapped_column(sa.ForeignKey("customer.id"), index=True)
    at: orm.Mapped[dt.datetime]
    customer: orm.Mapped[Customer] = orm.relationship(back_populates="orders")
    lines: orm.Mapped[list["Line"]] = orm.relationship(cascade="all, delete-orphan", order_by="Line.no")


class Line(Base):
    __tablename__ = "order_line"
    order_id: orm.Mapped[int] = orm.mapped_column(sa.ForeignKey("orders.id"), primary_key=True)
    no: orm.Mapped[int] = orm.mapped_column(primary_key=True)
    product_id: orm.Mapped[int] = orm.mapped_column(sa.ForeignKey("product.id"))
    amount: orm.Mapped[int]
    product: orm.Mapped[Product] = orm.relationship()


S = orm.sessionmaker(engine)


@step
def make_tables():
    Base.metadata.create_all(engine)
    Base.metadata.create_all(engine)  # asks whether they are there


@step
def add():
    with S.begin() as s:
        new, old = Tag(name="new"), Tag(name="old")
        ps = [Product(name=f"p{i}", price=D(i) + D("0.99"), weight=i / 3, tags=[new] if i % 2 else [new, old]) for i in range(20)]
        s.add_all(ps)
        s.flush()
        for i in range(10):
            c = Customer(name=f"c{i}", email=f"c{i}@x" if i else None, born=dt.date(1990, 1, i + 1), extra={"n": i, "deep": {"list": [1, "zwei", None]}}, seen=dt.datetime(2026, 5, 1, 12, tzinfo=dt.timezone.utc))
            for k in range(i % 4):
                c.orders.append(Order(at=dt.datetime(2026, 1, 1 + k, 10, 30), lines=[Line(no=n, product=ps[(i + n) % 20], amount=n + 1) for n in range(3)]))
            s.add(c)


@step
def read_back():
    with S() as s:
        c = s.scalars(sa.select(Customer).where(Customer.name == "c3")).one()
        assert (c.born, c.extra["deep"]["list"], c.active, type(c.key)) == (dt.date(1990, 1, 4), [1, "zwei", None], True, uuid.UUID)
        assert c.seen == dt.datetime(2026, 5, 1, 12, tzinfo=dt.timezone.utc), c.seen
        assert abs(c.made - dt.datetime.now()) < dt.timedelta(days=1)
        assert [len(o.lines) for o in c.orders] == [3, 3, 3]
        assert s.get(Customer, c.id) is c and s.get(Customer, 999) is None
        p = s.scalars(sa.select(Product).where(Product.price == D("3.99"))).one()
        assert p.weight == 1.0 and p.stock == 0 and [t.name for t in p.tags] == ["new"]


@step
def eager_loading():
    with S() as s:
        q = sa.select(Customer).options(orm.joinedload(Customer.orders).joinedload(Order.lines).joinedload(Line.product)).order_by(Customer.id)
        assert sum(len(o.lines) for c in s.scalars(q).unique() for o in c.orders) == 39
        q = sa.select(Customer).options(orm.selectinload(Customer.orders).selectinload(Order.lines)).order_by(Customer.id)
        assert [len(c.orders) for c in s.scalars(q)] == [0, 1, 2, 3, 0, 1, 2, 3, 0, 1]
        q = sa.select(Product).options(orm.subqueryload(Product.tags)).order_by(Product.id)
        assert [len(p.tags) for p in s.scalars(q)] == [2, 1] * 10


@step
def questions():
    with S() as s:
        page = sa.select(Customer.name).order_by(Customer.id.desc()).limit(3).offset(2)
        assert s.scalars(page).all() == ["c7", "c6", "c5"]
        total = sa.func.sum(Line.amount * Product.price)
        q = sa.select(Customer.name, sa.func.count(Order.id.distinct()), total).join(Customer.orders).join(Order.lines).join(Line.product).group_by(Customer.name).having(total > 10).order_by(total.desc(), Customer.name)
        r = s.execute(q).all()
        assert r[0].name == "c7" and r[0][1] == 3 and isinstance(r[0][2], D), r
        assert s.scalar(sa.select(sa.func.count()).select_from(Customer).where(Customer.email.is_(None))) == 1
        assert s.scalars(sa.select(Customer.name).where(Customer.name.in_(["c1", "c2", "zz"]), Customer.active).order_by(Customer.name)).all() == ["c1", "c2"]
        assert s.scalars(sa.select(Customer.name).where(Customer.name.ilike("C1%"))).all() == ["c1"]
        assert s.scalars(sa.select(Customer.name).where(Customer.extra["n"].as_integer() == 4)).all() == ["c4"]
        assert s.scalars(sa.select(Customer.name).where(Customer.extra.contains({"n": 5}))).all() == ["c5"]
        assert s.scalars(sa.select(Customer.name).where(~Customer.orders.any()).order_by(Customer.id)).all() == ["c0", "c4", "c8"]
        rank = sa.func.row_number().over(partition_by=Order.customer_id, order_by=Order.at.desc()).label("r")
        sub = sa.select(Order.id, rank).subquery()
        assert s.scalar(sa.select(sa.func.count()).select_from(sub).where(sub.c.r == 1)) == 7
        big = sa.select(Order.customer_id, sa.func.count().label("n")).group_by(Order.customer_id).cte("big")
        assert s.scalar(sa.select(sa.func.max(big.c.n))) == 3
        assert s.execute(sa.select(sa.case((Product.price > 10, "dear"), else_="cheap").label("k"), sa.func.count()).group_by("k").order_by("k")).all() == [("cheap", 10), ("dear", 10)]
        assert s.scalar(sa.select(sa.func.coalesce(Customer.email, "none")).where(Customer.name == "c0")) == "none"
        assert s.scalar(sa.select(sa.extract("year", Order.at)).limit(1)) == 2026
        assert s.scalar(sa.select(sa.func.date_trunc("month", Order.at)).limit(1)) == dt.datetime(2026, 1, 1)
        u = sa.union_all(sa.select(Tag.name), sa.select(Customer.name)).subquery()
        assert s.scalar(sa.select(sa.func.count()).select_from(u)) == 12
        assert s.scalar(sa.select(sa.exists().where(Customer.name == "c1")))


@step
def change_and_delete():
    with S.begin() as s:
        p = s.scalars(sa.select(Product).where(Product.name == "p1")).one()
        p.price = D("7.50")
        s.flush()
        assert p.version == 2
        c = s.scalars(sa.select(Customer).where(Customer.name == "c3")).one()
        s.delete(c)  # with its orders and lines
    with S.begin() as s:
        assert s.scalar(sa.select(sa.func.count()).select_from(Order)) == 10
        r = s.execute(sa.update(Product).where(Product.price < 5).values(stock=Product.stock + 5).returning(Product.id))
        assert len(r.all()) == 4
        assert s.execute(sa.delete(Customer).where(Customer.name == "c0")).rowcount == 1


@step
def lost_update_is_seen():
    with S() as a, S() as b:
        x, y = a.get(Product, 5), b.get(Product, 5)
        x.price = D("1")
        a.commit()
        y.price = D("2")
        try:
            b.commit()
            raise AssertionError("not seen")
        except orm.exc.StaleDataError:
            b.rollback()


@step
def errors_are_its_own():
    for make, word in ((lambda: Tag(name="new"), "UniqueViolation"), (lambda: Order(customer_id=12345, at=dt.datetime(2026, 1, 1)), "ForeignKeyViolation"), (lambda: Product(name="x", price=D("-1")), "CheckViolation"), (lambda: Tag(name=None), "NotNullViolation")):
        with S() as s:
            s.add(make())
            try:
                s.commit()
                raise AssertionError(word + " not raised")
            except IntegrityError as x:
                assert type(x.orig).__name__ == word, x.orig
                if word != "NotNullViolation":
                    assert x.orig.diag.constraint_name, "the constraint's name is not told"
    with S() as s:
        try:
            s.scalars(sa.select(Tag).where(Tag.name == "nobody")).one()
        except NoResultFound:
            pass


@step
def savepoints():
    with S.begin() as s:
        s.add(Tag(name="kept"))
        s.flush()
        try:
            with s.begin_nested():
                s.add(Tag(name="new"))
        except IntegrityError:
            pass
        s.add(Tag(name="kept too"))
    with S() as s:
        assert s.scalar(sa.select(sa.func.count()).select_from(Tag)) == 4


@step
def upsert_and_many():
    with S.begin() as s:
        q = insert(Tag).values([{"name": "new"}, {"name": "fresh"}])
        s.execute(q.on_conflict_do_nothing(index_elements=["name"]))
        s.execute(insert(Product).values(id=1, name="again", price=3, version=1).on_conflict_do_update(index_elements=[Product.id], set_={"name": "again"}))
        ids = s.scalars(sa.insert(Product).returning(Product.id, sort_by_parameter_order=True), [{"name": f"m{i}", "price": i, "version": 1} for i in range(2500)]).all()
        assert len(set(ids)) == 2500 and s.get(Product, ids[7]).name == "m7"
        assert s.get(Product, 1).name == "again"
        s.execute(sa.update(Product), [{"id": i, "name": "all", "version": 1} for i in ids[:10]])


@step
def locks():
    with S() as a, S() as b:
        assert a.scalars(sa.select(Product.id).where(Product.id == 2).with_for_update()).all() == [2]
        assert b.scalars(sa.select(Product.id).where(Product.id.in_([2, 3])).order_by(Product.id).with_for_update(skip_locked=True)).all() == [3]
        a.rollback(), b.rollback()
    with engine.connect().execution_options(isolation_level="SERIALIZABLE") as c:
        assert c.scalar(sa.select(sa.func.count()).select_from(Tag)) == 5
    with engine.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        assert c.scalar(sa.text("SELECT 1")) == 1


@step
def read_the_schema():
    i = sa.inspect(engine)
    assert set(i.get_table_names()) == {"tag", "customer", "product", "orders", "order_line", "product_tag"}
    cols = {c["name"]: c for c in i.get_columns("customer")}
    assert isinstance(cols["name"]["type"], sa.String) and cols["name"]["type"].length == 80, cols["name"]
    assert not cols["name"]["nullable"] and cols["email"]["nullable"]
    assert isinstance(cols["extra"]["type"], JSONB) and isinstance(cols["key"]["type"], sa.Uuid), (cols["extra"], cols["key"])
    assert cols["seen"]["type"].timezone and not cols["made"]["type"].timezone, (cols["seen"], cols["made"])
    price = {c["name"]: c for c in i.get_columns("product")}["price"]["type"]
    assert (price.precision, price.scale) == (10, 2)
    assert i.get_pk_constraint("order_line")["constrained_columns"] == ["order_id", "no"]
    f = i.get_foreign_keys("orders")
    assert [(x["constrained_columns"], x["referred_table"], x["referred_columns"]) for x in f] == [(["customer_id"], "customer", ["id"])], f
    assert {x["name"]: x["unique"] for x in i.get_indexes("customer")}["ix_customer_name"] is False
    assert [x["column_names"] for x in i.get_unique_constraints("customer")] == [["email"]]
    assert [x["name"] for x in i.get_check_constraints("product")] == ["price_not_negative"]
    m = sa.MetaData()
    m.reflect(engine)
    assert len(m.tables) == 6 and m.tables["orders"].c.customer_id.foreign_keys


@step
def change_the_schema():
    with engine.begin() as c:
        for q in ("ALTER TABLE tag ADD COLUMN colour VARCHAR(10) DEFAULT 'red' NOT NULL", "ALTER TABLE tag ALTER COLUMN colour DROP DEFAULT", "ALTER TABLE tag ALTER COLUMN colour TYPE TEXT",
                  "ALTER TABLE tag RENAME COLUMN colour TO color", "CREATE INDEX ix_tag_color ON tag (color)", "ALTER TABLE tag ADD CONSTRAINT uq_two UNIQUE (name, color)", "ALTER TABLE tag DROP CONSTRAINT uq_two",
                  "DROP INDEX ix_tag_color", "ALTER TABLE tag DROP COLUMN color"):
            c.execute(sa.text(q))


@step
def comments():
    with engine.begin() as c:
        c.execute(sa.text("COMMENT ON TABLE tag IS 'words'"))


@step
def arrays():
    t = sa.Table("arr", sa.MetaData(), sa.Column("id", sa.Integer, primary_key=True), sa.Column("v", ARRAY(sa.Integer)))
    t.create(engine)
    with engine.begin() as c:
        c.execute(t.insert(), [{"id": 1, "v": [1, 2]}, {"id": 2, "v": []}, {"id": 3, "v": None}])
        assert c.execute(sa.select(t).order_by(t.c.id)).all() == [(1, [1, 2]), (2, []), (3, None)]
        assert c.scalars(sa.select(t.c.id).where(t.c.v.any(2))).all() == [1]
    t.drop(engine)


@step
def drop_tables():
    Base.metadata.drop_all(engine)
    assert sa.inspect(engine).get_table_names() == []


run()
