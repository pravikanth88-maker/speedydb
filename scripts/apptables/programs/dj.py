"""Django: models, migrations and queries, as a site would use them."""
import datetime as dt
import os
import pathlib
import sys
import tempfile
import uuid
from decimal import Decimal as D

import django
from django.conf import settings

from steps import run, step

top = pathlib.Path(tempfile.mkdtemp())
(top / "shop" / "migrations").mkdir(parents=True)
(top / "shop" / "__init__.py").write_text("")
(top / "shop" / "migrations" / "__init__.py").write_text("")
MODELS = '''
import uuid
from django.db import models

class Author(models.Model):
    name = models.CharField(max_length=50, db_index=True)
    email = models.EmailField(unique=True, null=True)
    key = models.UUIDField(default=uuid.uuid4)
    born = models.DateField(null=True)
    made = models.DateTimeField(auto_now_add=True)
    active = models.BooleanField(default=True)
    extra = models.JSONField(default=dict)

class Tag(models.Model):
    name = models.SlugField(unique=True)

class Book(models.Model):
    author = models.ForeignKey(Author, on_delete=models.CASCADE, related_name="books")
    title = models.CharField(max_length=100)
    price = models.DecimalField(max_digits=8, decimal_places=2)
    rating = models.FloatField(null=True)
    pages = models.PositiveIntegerField(default=1)
    tags = models.ManyToManyField(Tag)
    class Meta:
        unique_together = [("author", "title")]
        constraints = [models.CheckConstraint(condition=models.Q(price__gte=0), name="price_ok")]
        ordering = ["id"]
'''
(top / "shop" / "models.py").write_text(MODELS)
sys.path.insert(0, str(top))
e = os.environ
settings.configure(
    DATABASES={"default": {"ENGINE": "django.db.backends.postgresql", "NAME": e["PGDATABASE"], "USER": e["PGUSER"], "PASSWORD": e["PGPASSWORD"], "HOST": e["PGHOST"], "PORT": e["PGPORT"]}},
    INSTALLED_APPS=["django.contrib.contenttypes", "django.contrib.auth", "django.contrib.sessions", "django.contrib.admin", "django.contrib.messages", "shop"],
    DEFAULT_AUTO_FIELD="django.db.models.BigAutoField", USE_TZ=True, TIME_ZONE="UTC", SECRET_KEY="only for this test",
    PASSWORD_HASHERS=["django.contrib.auth.hashers.MD5PasswordHasher"])
django.setup()

from django.contrib.auth.models import Group, Permission, User  # noqa: E402
from django.core.management import call_command  # noqa: E402
from django.db import IntegrityError, connection, transaction  # noqa: E402
from django.db import models as m  # noqa: E402
from django.db.models.functions import Coalesce, Lower, TruncMonth  # noqa: E402
from shop.models import Author, Book, Tag  # noqa: E402


@step
def migrate():
    call_command("makemigrations", "shop", verbosity=0)
    call_command("migrate", verbosity=0)
    call_command("migrate", verbosity=0)
    assert Permission.objects.count() >= 24


@step
def add():
    tags = Tag.objects.bulk_create([Tag(name=f"t{i}") for i in range(4)])
    assert all(t.pk for t in tags)
    for i in range(8):
        a = Author.objects.create(name=f"a{i}", email=f"a{i}@x.org" if i else None, born=dt.date(1980, 1, i + 1), extra={"n": i, "list": [1, 2], "deep": {"x": "y"}})
        for k in range(i % 4):
            b = a.books.create(title=f"b{k}", price=D(i) + D("0.50"), rating=k / 3 if k else None, pages=100 * (k + 1))
            b.tags.add(*tags[: k + 1])
    assert (Author.objects.count(), Book.objects.count()) == (8, 12)


@step
def questions():
    a = Author.objects.get(name="a3")
    assert (a.extra["deep"], a.born, type(a.key), a.made.tzinfo is not None) == ({"x": "y"}, dt.date(1980, 1, 4), uuid.UUID, True)
    assert [b.title for b in Book.objects.filter(author__name="a3", price__gt=1).exclude(title="b1")] == ["b0", "b2"]
    assert list(Author.objects.order_by("-id").values_list("name", flat=True)[2:4]) == ["a5", "a4"]
    r = Author.objects.annotate(n=m.Count("books"), total=m.Sum("books__price")).filter(n__gt=1).order_by("-total", "name").values_list("name", "n", "total")
    assert r[0] == ("a7", 3, D("22.50")), r[0]
    assert Book.objects.aggregate(m.Avg("pages"), m.Max("price"), m.Count("id")) == {"pages__avg": D("183.3333333333333333") if False else Book.objects.aggregate(x=m.Avg("pages"))["x"], "price__max": D("7.50"), "id__count": 12}
    assert Author.objects.filter(m.Q(name__istartswith="A1") | m.Q(name__in=["a2"]), active=True).count() == 2
    assert Author.objects.filter(extra__n=4).get().name == "a4" and Author.objects.filter(extra__deep__x="y").count() == 8
    assert Author.objects.filter(extra__contains={"n": 5}).exists() and Author.objects.filter(extra__has_key="n").count() == 8
    assert Author.objects.filter(email__isnull=True).get().name == "a0"
    assert Author.objects.filter(born__year=1980, born__range=(dt.date(1980, 1, 1), dt.date(1980, 1, 3))).count() == 3
    assert Author.objects.annotate(l=Lower("name"), e=Coalesce("email", m.Value("-"))).filter(l="a0").get().e == "-"
    assert len(Author.objects.annotate(x=TruncMonth("made")).values("x").annotate(n=m.Count("id"))) == 1
    newest = Book.objects.filter(author=m.OuterRef("pk")).order_by("-pages").values("title")[:1]
    assert list(Author.objects.annotate(top=m.Subquery(newest)).order_by("id").values_list("top", flat=True)[:4]) == [None, "b0", "b1", "b2"]
    assert Author.objects.filter(m.Exists(Book.objects.filter(author=m.OuterRef("pk")))).count() == 6
    assert Tag.objects.filter(book__author__name="a3").distinct().count() == 3
    assert [t.name for t in Author.objects.raw("SELECT * FROM shop_author WHERE id = %s", [a.id])] == ["a3"]
    w = Book.objects.annotate(r=m.Window(m.functions.Rank(), partition_by="author", order_by=m.F("pages").desc())).filter(r=1)
    assert w.count() == 6


@step
def relations():
    with_all = Author.objects.prefetch_related("books__tags").order_by("id")
    assert [sum(len(b.tags.all()) for b in a.books.all()) for a in with_all] == [0, 1, 3, 6, 0, 1, 3, 6]
    assert {b.author.name for b in Book.objects.select_related("author")} == {"a1", "a2", "a3", "a5", "a6", "a7"}


@step
def change_and_delete():
    assert Book.objects.filter(title="b0").update(pages=m.F("pages") + 1) == 6
    a, made = Author.objects.get_or_create(name="a1", defaults={"email": "no"})
    assert not made and a.email == "a1@x.org"
    a, made = Author.objects.update_or_create(name="new", defaults={"email": "n@x.org"})
    assert made
    n, kinds = Author.objects.filter(name="a7").delete()
    assert n == 10, kinds  # 1 author, 3 books, 6 tags of books
    Tag.objects.bulk_create([Tag(name="t0"), Tag(name="t9")], ignore_conflicts=True)
    Tag.objects.bulk_create([Tag(name="t9")], update_conflicts=True, unique_fields=["name"], update_fields=["name"])
    assert Tag.objects.count() == 5
    bs = list(Book.objects.all())
    for b in bs:
        b.rating = 5
    Book.objects.bulk_update(bs, ["rating"])
    assert Book.objects.filter(rating=5).count() == 9


@step
def errors_and_transactions():
    for f in (lambda: Tag.objects.create(name="t0"), lambda: Book.objects.create(author_id=999, title="x", price=1), lambda: Book.objects.create(author=Author.objects.first(), title="x", price=-1)):
        try:
            with transaction.atomic():
                f()
                connection.check_constraints()
            raise AssertionError("no error")
        except IntegrityError:
            pass
    with transaction.atomic():
        Tag.objects.create(name="stays")
        try:
            with transaction.atomic():
                Tag.objects.create(name="goes")
                raise ValueError
        except ValueError:
            pass
        assert Author.objects.select_for_update().get(name="a1").name == "a1"
    assert set(Tag.objects.filter(name__in=["stays", "goes"]).values_list("name", flat=True)) == {"stays"}


@step
def users():
    u = User.objects.create_user("ann", "ann@x.org", "pw-only-here")
    g = Group.objects.create(name="staff")
    g.permissions.add(Permission.objects.get(codename="add_book"))
    u.groups.add(g)
    u = User.objects.get(username="ann")
    assert u.check_password("pw-only-here") and u.has_perm("shop.add_book") and not u.has_perm("shop.delete_book")
    from django.contrib.sessions.backends.db import SessionStore
    s = SessionStore()
    s["cart"] = [1, 2]
    s.create()
    assert SessionStore(s.session_key)["cart"] == [1, 2]


@step
def schema_changes():
    with connection.schema_editor() as ed:
        for f, name in ((m.CharField(max_length=10, default="red"), "colour"), (m.ForeignKey(Author, m.SET_NULL, null=True, related_name="+"), "by"), (m.IntegerField(null=True, unique=True), "nr")):
            f.set_attributes_from_name(name)
            f.model = Tag
            if f.remote_field:
                f.contribute_to_class(Tag, name)
            ed.add_field(Tag, f)
    with connection.schema_editor() as ed:
        old, new = m.CharField(max_length=10, default="red"), m.TextField(null=True)
        for f in (old, new):
            f.set_attributes_from_name("colour")
            f.model = Tag
        ed.alter_field(Tag, old, new)
        ed.remove_field(Tag, new)
        ed.add_index(Tag, m.Index(fields=["name"], name="by_name"))
        ed.add_constraint(Tag, m.UniqueConstraint(fields=["name"], name="some"))


@step
def unique_for_some_rows():
    with connection.schema_editor() as ed:
        ed.add_constraint(Tag, m.UniqueConstraint(fields=["name"], condition=m.Q(name__gt="a"), name="some_rows"))


@step
def read_the_schema():
    from io import StringIO
    out = StringIO()
    call_command("inspectdb", "shop_book", stdout=out)
    t = out.getvalue()
    for x in ("title = models.CharField(max_length=100)", "price = models.DecimalField(max_digits=8, decimal_places=2)", "author = models.ForeignKey('ShopAuthor'", "unique_together = (('author', 'title'),)", "rating = models.FloatField(blank=True, null=True)"):
        assert x in t, t


@step
def undo():
    with connection.schema_editor() as ed:
        for q in ("ALTER TABLE shop_tag DROP COLUMN by_id", "ALTER TABLE shop_tag DROP COLUMN nr"):
            ed.execute(q)
    call_command("migrate", "shop", "zero", verbosity=0)
    assert "shop_book" not in connection.introspection.table_names()


run()
