#!/usr/bin/env python3
"""Flink SQL (datamesh-dataproducts/dataproduct-*/flink/*.sql) から、トピック間の「出力 ← 入力」を読み取って lineage.json にする。

読むだけ (SQL は変えない)。用語集の calculatedFrom の候補を、プロダクトの入出力の総当たりではなく、SQL に書かれた実際の読み取りで決めるための材料。
  python3 tools/sql_lineage.py ../datamesh-dataproducts > lineage.json
- INSERT INTO <シンク> ... FROM/JOIN <ソース> の、ソースを辿る。CREATE VIEW は、中身の FROM を辿って、元の表まで解く。
- 表名はトピック (CREATE TABLE の 'topic') に直す。${ORDER_EVENTS_TOPIC} などの変数は、ENV の対応で、サイト接頭辞 (shop-asite. など) を除く。
- シンクが Iceberg の INSERT は、トピックではないので入れない。
- 解けないもの (CREATE TABLE のない名前) は、`?名前` のまま残す。推測で埋めない。
"""
import glob, json, os, re, sys

ENV = {"ORDER_EVENTS_TOPIC": "dataproduct-order-events", "ORDERS_IN_TOPIC": "orders-in", "ORDERS_UP_TOPIC": "orders-up",
       "EIGHTY_SIX_TOPIC": "eighty-six", "INVENTORY_EVENTS_TOPIC": "dataproduct-inventory-events"}
KW = {"select", "where", "group", "order", "on", "as", "lateral", "table", "tumble", "hop", "cumulate", "unnest", "values",
      "inner", "left", "right", "full", "cross", "outer", "join", "using", "and", "or"}


def norm(t):
    t = re.sub(r"\$\{(\w+)\}", lambda m: ENV.get(m.group(1), m.group(0)), t)
    return re.sub(r"^shop-[abc]site\.", "", t)


def strip(s):
    return re.sub(r"--[^\n]*", " ", re.sub(r"/\*.*?\*/", " ", s, flags=re.S))


def froms(body):
    out = []
    for m in re.finditer(r"(?:FROM|JOIN)\s+(?:TABLE\s*\(\s*(?:TUMBLE|HOP|CUMULATE)\s*\(\s*TABLE\s+)?([`\w.]+)", body, re.I):
        n = m.group(1).strip("`")
        if n.lower() not in KW and n not in out: out.append(n)
    return out


def parse(sql):
    """1 ファイルの SQL から [(シンクのトピック, [入力のトピック])]。Iceberg へのシンクは入れない。"""
    sql = re.sub(r"EXECUTE\s+STATEMENT\s+SET\s+BEGIN", ";", strip(sql), flags=re.I)
    sql = re.sub(r"\bEND\s*;", ";", sql, flags=re.I)
    tab, view, ins = {}, {}, []
    for st in [x for x in re.split(r";\s*(?:\n|$)", sql) if x.strip()]:
        m = re.match(r"\s*CREATE\s+(?:TEMPORARY\s+)?TABLE\s+(?:IF NOT EXISTS\s+)?([`\w.]+)", st, re.I)
        if m:
            w = re.search(r"WITH\s*\((.*)\)\s*$", st, re.S | re.I)
            tp = re.search(r"'topic'\s*=\s*'([^']+)'", w.group(1)) if w else None
            cn = re.search(r"'connector'\s*=\s*'([^']+)'", w.group(1)) if w else None
            tab[m.group(1).strip("`")] = dict(topic=norm(tp.group(1)) if tp else "", conn=cn.group(1) if cn else "")
            continue
        m = re.match(r"\s*CREATE\s+(?:TEMPORARY\s+)?VIEW\s+([`\w.]+)\s+AS\s+(.*)", st, re.I | re.S)
        if m: view[m.group(1).strip("`")] = froms(m.group(2)); continue
        m = re.match(r"\s*INSERT\s+INTO\s+([`\w.]+)\s+(.*)", st, re.I | re.S)
        if m: ins.append((m.group(1).strip("`"), froms(m.group(2))))

    def leaves(n, seen=()):
        return [x for v in view[n] for x in leaves(v, seen + (n,))] if n in view and n not in seen else [n]

    out = []
    for sink, srcs in ins:
        t = tab.get(sink, {})
        if not t.get("topic") or t.get("conn") not in ("kafka", "upsert-kafka"): continue      # Iceberg などは、トピックではない
        ls = []
        for s in srcs:
            for l in leaves(s):
                x = tab.get(l, {}).get("topic") or "?" + l
                if x not in ls: ls.append(x)
        out.append((t["topic"], ls))
    return out


def build(root):
    edges, seen = [], set()
    for f in sorted(glob.glob(os.path.join(root, "dataproduct", "dataproduct-*", "flink", "*.sql"))):
        for sink, ls in parse(open(f, encoding="utf-8").read()):
            for src in ls:
                if (sink, src) in seen: continue
                seen.add((sink, src)); edges.append({"to": sink, "from": src, "file": os.path.relpath(f, root)})
    return {"source": "flink-sql", "edges": edges}


if __name__ == "__main__":
    if len(sys.argv) != 2: sys.exit("使い方: python3 tools/sql_lineage.py <datamesh-dataproducts のパス> > lineage.json")
    print(json.dumps(build(sys.argv[1]), ensure_ascii=False, indent=1))
