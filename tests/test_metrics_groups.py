import os, re

HTML = open(os.path.join(os.path.dirname(os.path.dirname(__file__)), "static", "console.html"), encoding="utf-8").read()


def _block(start, end):
    i = HTML.index(start)
    return HTML[i:HTML.index(end, i)]


def test_every_proposal_kind_with_a_label_belongs_to_a_metrics_group():
    labels = set(re.findall(r'(\w+):"', _block("const KIND_LBL={", "};")))
    grouped = set(re.findall(r'"(\w+)"', _block("const MGROUPS=[", "];")))
    assert labels - grouped == set(), "承認の状況のまとめに入っていない種類 (「その他」に落ちる): %s" % sorted(labels - grouped)
