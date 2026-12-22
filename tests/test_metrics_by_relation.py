import os, sys, tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
import watch as W


def G(i, rel, status, auto=False):
    d = dict(by="auto" if auto else "nmushino", seconds=60, **({"auto": True} if auto else {}))
    return dict(id=i, kind="glossary_relation", status=status, action=dict(type="om_relation", relation=rel), decision=d if status != "open" else None)


def test_glossary_relation_is_split_by_relation():
    old = W.WATCH_FILE; W.WATCH_FILE = os.path.join(tempfile.mkdtemp(), "watch.json")
    try:
        W._save({"snapshot": {}, "proposals": [G("1", "calculatedFrom", "approved"), G("2", "calculatedFrom", "approved", auto=True),
                 G("3", "partOf", "approved"), G("4", "partOf", "rejected"), G("5", "relatedTo", "approved"), dict(id="6", kind="app_candidate", status="open")]})
        m = W.metrics()
    finally:
        W.WATCH_FILE = old
    assert set(m) == {"glossary_relation:calculatedFrom", "glossary_relation:partOf", "glossary_relation:relatedTo", "app_candidate"}
    c = m["glossary_relation:calculatedFrom"]
    assert c["approved"] == 2 and c["rejected"] == 0 and c["approve_rate"] == 1.0 and c["auto"] == 1
    p = m["glossary_relation:partOf"]
    assert p["approved"] == 1 and p["rejected"] == 1 and p["approve_rate"] == 0.5 and p["auto"] == 0
    assert m["app_candidate"]["auto"] == 0


def test_metric_key_without_relation_falls_back_to_kind():
    assert W.metric_key(dict(kind="glossary_relation")) == "glossary_relation"
    assert W.metric_key(dict(kind="topic_added")) == "topic_added"
