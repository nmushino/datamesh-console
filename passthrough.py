"""承認で Sync できる配備物 (全項目コピーの Flink ジョブなど) を、依頼から決定的に作る。AI は使わない。

元の Topic (Avro・Confluent 形式) を、そのまま出力 Topic にコピーするだけの Flink ジョブ。変換・マスキング・項目の絞り込みは、しない。
作るもの (リポジトリの相対パス):
  dataproduct/dataproduct-<名前>/schema/<名前>.avsc          元のスキーマ (Registry の最新)。subject は <名前>-value
  dataproduct/dataproduct-<名前>/flink/<名前>-copy.sql       全項目コピー (pipeline.name = <名前>/copy)
  dataproduct/dataproduct-<名前>/deploy/topics.yaml          出力 KafkaTopic
  上の 3 つから gen_deploy.py (datamesh-dataproducts/release の複製) が作るもの: kustomization・jobs・sites/<site>/<名前>・Application

作れないとき (supported=False) は、理由を返す。そのときは、定義と雛形だけを出す (Sync しても動くものは、無い)。
- Registry に <topic>-value が無い (JSON の Topic の可能性がある)・Avro の型が対応外・項目名が、使えない名前
- 個人情報の判定は、ここでは、しない。判定は、承認のときに、人が決める (含む → Sync を許さない)。
注意: 元のキー (key) は引き継がない (出力のキーは null)。元の読み始めは、group-offsets (履歴の二重の取り込みを防ぐ)。
"""
import json
import re
import tempfile
from pathlib import Path

import gen_deploy

SITE_DIR = {"A": "asite", "B": "bsite", "C": "csite"}
_PRIM = {"string": "STRING", "int": "INT", "long": "BIGINT", "float": "FLOAT", "double": "DOUBLE", "boolean": "BOOLEAN", "bytes": "BYTES"}
_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]{0,63}$")
# Flink SQL で、列名にそのまま書くと、構文エラーになりうる語。バッククォートで囲む
_RESERVED = {"timestamp", "time", "date", "value", "key", "user", "group", "order", "table", "column", "default", "interval", "position",
             "rank", "row", "type", "year", "month", "day", "hour", "minute", "second", "count", "sum", "end", "from", "select", "where",
             "with", "to", "in", "is", "as", "by", "on", "name", "role", "level", "result", "source", "target", "description", "comment"}


class Unsupported(Exception):
    pass


def _named(t, out, ns=""):
    """名前のある型 (record / enum / fixed) を、名前と完全名で集める"""
    if isinstance(t, list):
        for x in t: _named(x, out, ns)
    elif isinstance(t, dict):
        ty = t.get("type")
        if ty in ("record", "enum", "fixed") and t.get("name"):
            n = t["name"]
            space = t.get("namespace") or (n.rsplit(".", 1)[0] if "." in n else ns)
            full = n if "." in n else (space + "." + n if space else n)
            out[full] = t
            out.setdefault(n.rsplit(".", 1)[-1], t)
            ns = space
        if ty == "record":
            for f in t.get("fields", []): _named(f.get("type"), out, ns)
        elif ty == "array": _named(t.get("items"), out, ns)
        elif ty == "map": _named(t.get("values"), out, ns)
        elif isinstance(ty, (dict, list)): _named(ty, out, ns)


def _col(name):
    if not _IDENT.match(name): raise Unsupported("項目名 '%s' は、Flink の列名にできません" % name)
    return "`%s`" % name if name.lower() in _RESERVED else name


def flink_type(t, named, depth=0):
    if depth > 8: raise Unsupported("入れ子が深すぎます")
    if isinstance(t, str):
        if t in _PRIM: return _PRIM[t]
        if t in named: return flink_type(named[t], named, depth + 1)
        raise Unsupported("未知の型 '%s'" % t)
    if isinstance(t, list):
        nn = [x for x in t if x != "null"]
        if len(nn) != 1: raise Unsupported("複数の型を取る union は、対応外です")
        return flink_type(nn[0], named, depth + 1)
    if not isinstance(t, dict): raise Unsupported("読めない型")
    ty, lt = t.get("type"), t.get("logicalType")
    if lt == "decimal" and ty in ("bytes", "fixed"): return "DECIMAL(%d, %d)" % (int(t.get("precision", 10)), int(t.get("scale", 0)))
    if lt == "date" and ty == "int": return "DATE"
    if lt == "timestamp-millis" and ty == "long": return "TIMESTAMP(3)"
    if lt == "timestamp-micros" and ty == "long": return "TIMESTAMP(6)"
    if lt == "time-millis" and ty == "int": return "TIME(3)"
    if lt == "uuid" and ty == "string": return "STRING"
    if lt: raise Unsupported("logicalType '%s' は、対応外です" % lt)
    if ty == "record":
        fs = t.get("fields") or []
        if not fs: raise Unsupported("項目のない record")
        return "ROW<%s>" % ", ".join("%s %s" % (_col(f["name"]), flink_type(f["type"], named, depth + 1)) for f in fs)
    if ty == "array": return "ARRAY<%s>" % flink_type(t["items"], named, depth + 1)
    if ty == "map": return "MAP<STRING, %s>" % flink_type(t["values"], named, depth + 1)
    if ty == "enum": return "STRING"
    if ty == "fixed": raise Unsupported("fixed は、対応外です")
    if isinstance(ty, (str, dict, list)): return flink_type(ty, named, depth + 1)
    raise Unsupported("読めない型")


def columns(schema_text):
    """元のスキーマ (JSON の文字列) → [(列名, Flink の型)]。トップは record であること"""
    try: sch = json.loads(schema_text)
    except Exception: raise Unsupported("スキーマを JSON として読めません")
    if not isinstance(sch, dict) or sch.get("type") != "record" or not sch.get("fields"):
        raise Unsupported("スキーマのトップが record ではありません")
    named = {}
    _named(sch, named)
    return [(_col(f["name"]), flink_type(f["type"], named)) for f in sch["fields"]]


def build_sql(r, cols):
    slug = r["name"].replace("-", "_")
    ddl = ",\n".join("    %s %s" % c for c in cols)
    sel = ",\n".join("    %s" % c[0] for c in cols)
    return """-- 全項目コピー: %(src)s (%(site)s サイト) → %(out)s
-- 生成: Datamesh Console (topic_onboarding)。変換・マスキング・項目の絞り込みは、していない。キー (key) は引き継がない。
-- 元の読み始めは group-offsets (履歴の二重の取り込みを防ぐ。位置が無いときだけ earliest)。履歴も全部コピーしたいときは、人が変える。
SET 'execution.checkpointing.interval' = '10s';
SET 'execution.checkpointing.mode' = 'EXACTLY_ONCE';

CREATE TABLE %(slug)s_src (
%(ddl)s
) WITH (
    'connector' = 'kafka',
    'topic' = '%(src)s',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'properties.group.id' = '%(name)s-copy',
    'scan.startup.mode' = 'group-offsets',
    'properties.auto.offset.reset' = 'earliest',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7'
);

CREATE TABLE %(slug)s_out (
%(ddl)s
) WITH (
    'connector' = 'kafka',
    'topic' = '%(out)s',
    'properties.bootstrap.servers' = '${KAFKA_BOOTSTRAP_URLS}',
    'value.format' = 'avro-confluent',
    'value.avro-confluent.url' = '${APICURIO_REGISTRY_URL}/apis/ccompat/v7',
    'value.avro-confluent.subject' = '%(name)s-value',
    'sink.delivery-guarantee' = 'exactly-once',
    'sink.transactional-id-prefix' = '%(name)s-copy-sink',
    'properties.transaction.timeout.ms' = '60000'
);

SET 'pipeline.name' = '%(name)s/copy';
INSERT INTO %(slug)s_out
SELECT
%(sel)s
FROM %(slug)s_src;
""" % dict(src=r["source_topic"], site=r["site"], out=r["output_topic"], name=r["name"], slug=slug, ddl=ddl, sel=sel)


def build_topics(r):
    return """# 出力 Topic (生成: Datamesh Console)。shop-cluster は auto.create.topics.enable: false のため、ジョブ投入前に作る。
apiVersion: kafka.strimzi.io/v1
kind: KafkaTopic
metadata:
  name: %s
  namespace: quarkusdroneshop-demo
  labels:
    strimzi.io/cluster: shop-cluster
spec:
  partitions: 3
  replicas: 3
  config:
    retention.ms: 604800000
    segment.bytes: 1073741824
""" % r["output_topic"]


def build(r, schema_text, format_hint):
    """→ dict(supported, reason, files=[{path, content}], columns=<列数>)。例外は出さない"""
    try:
        if format_hint != "avro-confluent":
            raise Unsupported("Registry に %s-value (Avro・Confluent 形式) の登録が無く、JSON の Topic の可能性があります。全項目コピーは、Avro の Topic だけです" % r["source_topic"])
        cols = columns(schema_text)
        product = "dataproduct-%s" % r["name"]
        sd = SITE_DIR[r["site"]]
        pdir = "dataproduct/" + product             # プロダクトは、dataproduct/ の下に置く
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            for rel, text in ((pdir + "/schema/%s.avsc" % r["name"], json.dumps(json.loads(schema_text), ensure_ascii=False, indent=2) + "\n"),
                              (pdir + "/flink/%s-copy.sql" % r["name"], build_sql(r, cols)),
                              (pdir + "/deploy/topics.yaml", build_topics(r))):
                (root / rel).parent.mkdir(parents=True, exist_ok=True)
                (root / rel).write_text(text, encoding="utf-8")
            files = []
            for path, text in gen_deploy.generate(product, [sd], topics=True, root=root).items():
                files.append(dict(path=str(path.relative_to(root)), content=text))
            for rel in (pdir + "/schema/%s.avsc" % r["name"], pdir + "/flink/%s-copy.sql" % r["name"], pdir + "/deploy/topics.yaml"):
                files.append(dict(path=rel, content=(root / rel).read_text(encoding="utf-8")))
        return dict(supported=True, reason="", files=sorted(files, key=lambda f: f["path"]), columns=len(cols))
    except Unsupported as e:
        return dict(supported=False, reason=str(e), files=[], columns=0)
    except Exception as e:                 # 生成の失敗で、依頼そのものを断らない (定義と雛形だけを出す)
        return dict(supported=False, reason="生成に失敗しました: %s" % str(e)[:120], files=[], columns=0)
