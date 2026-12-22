import json, os, sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import schema_compat as S

def rec(fields, name="Order"):
    return dict(type="record", name=name, fields=fields)
F = lambda n, t, **k: dict(name=n, type=t, **k)
OLD = rec([F("id", "string"), F("qty", "int")])


def test_added_field_needs_default_for_backward():
    new = rec([F("id", "string"), F("qty", "int"), F("note", "string")])
    r = S.check(OLD, new, "BACKWARD")
    assert r["compatible"] is False and r["problems"][0]["path"] == "$.note"
    assert S.check(OLD, rec([F("id", "string"), F("qty", "int"), F("note", "string", default="")]), "BACKWARD")["compatible"] is True


def test_removed_field_backward_ok_forward_needs_default():
    new = rec([F("id", "string")])
    assert S.check(OLD, new, "BACKWARD")["compatible"] is True
    r = S.check(OLD, new, "FORWARD")
    assert r["compatible"] is False and "$.qty" in r["problems"][0]["path"]
    assert S.check(OLD, new, "FULL")["compatible"] is False


def test_type_promotion_and_change():
    assert S.check(OLD, rec([F("id", "string"), F("qty", "long")]), "BACKWARD")["compatible"] is True     # int → long は読める
    assert S.check(OLD, rec([F("id", "string"), F("qty", "long")]), "FORWARD")["compatible"] is False      # long → int は読めない
    assert S.check(OLD, rec([F("id", "string"), F("qty", "string")]), "BACKWARD")["compatible"] is False


def test_union_enum_nested_and_named_refs():
    old = rec([F("s", dict(type="enum", name="St", symbols=["A", "B"])), F("n", ["null", "string"])])
    new = rec([F("s", dict(type="enum", name="St", symbols=["A", "B", "C"])), F("n", ["null", "string"])])
    assert S.check(old, new, "BACKWARD")["compatible"] is True           # 新しい読み手は、古い値を読める
    assert S.check(old, new, "FORWARD")["compatible"] is False           # 古い読み手は C を読めない
    nested_old = rec([F("a", rec([F("x", "int")], "In"))]); nested_new = rec([F("a", rec([F("x", "int"), F("y", "int")], "In"))])
    assert S.check(nested_old, nested_new, "BACKWARD")["problems"][0]["path"] == "$.a.y"
    ref = rec([F("a", rec([F("x", "int")], "In")), F("b", "In")])
    assert S.check(ref, ref, "FULL")["compatible"] is True


def test_unsupported_is_not_called_compatible():
    r = S.check(OLD, rec([F("id", "Unknown")]), "BACKWARD")
    assert r["compatible"] is None and "判定できません" in r["note"]
    assert S.check("not json", OLD)["compatible"] is None


def test_fields_pii_hint():
    f = {x["name"]: x for x in S.fields_of(rec([F("orderId", "string"), F("customer_email", "string"), F("qty", "int")]))}
    assert f["customer_email"]["pii_suspect"] and not f["orderId"]["pii_suspect"]


def test_fetch_and_summarize_with_fake_registry():
    v1, v2 = json.dumps(OLD), json.dumps(rec([F("id", "string"), F("qty", "int"), F("note", "string")]))
    def get(url, timeout=4):
        if "search/artifacts" in url: return json.dumps(dict(artifacts=[dict(id="orders-in-value", groupId="default")]))
        if url.endswith("/versions?limit=500&order=asc&orderby=createdOn"): return json.dumps(dict(versions=[dict(version="1"), dict(version="2")]))
        if url.endswith("/versions/1"): return v1
        if url.endswith("/versions/2"): return v2
        if "/artifacts/orders-in-value/rules/COMPATIBILITY" in url: raise OSError("404")
        if "admin/rules/COMPATIBILITY" in url: return json.dumps(dict(type="COMPATIBILITY", config="BACKWARD"))
        raise OSError(url)
    info = S.fetch("http://r", "orders-in-value", get=get)
    assert info["versions"] == 2 and info["rule"] == "BACKWARD" and info["rule_scope"] == "global"
    s = S.summarize(info)
    assert s["check"]["compatible"] is False and [f["name"] for f in s["fields"]] == ["id", "qty", "note"]
    assert S.fetch("http://r", "nothing", get=get)["error"].startswith("Registry に")
    assert "Registry を読めませんでした" in S.fetch("http://r", "x", get=lambda u, timeout=4: (_ for _ in ()).throw(OSError("down")))["error"]
