"""データプロダクトの出力トピックを読むサンプルコード生成と、ライブサンプリング (直近レコードの取得)。

トピックが載っているサイト (A/B/C) の外部リスナー・Apicurio Registry を使う。
値 (bootstrap/registry) は Console の環境変数 SITE_{A,B,C}_BOOTSTRAP / SITE_{A,B,C}_REGISTRY (deploy が自動検出)。
外部リスナーは認証なし (PLAINTEXT) のため資格情報は要らない。
"""
import io, json, os, re, time, urllib.request

NS = "quarkusdroneshop-demo"
_PII = re.compile(r"(customername|loyaltymemberid|^name$|email|phone)", re.I)


def site_of(DEF, topic):
    return (DEF.get("topic_sites") or {}).get(topic, "A")


def site_info(site):
    b = os.environ.get("SITE_%s_BOOTSTRAP" % site, "") or "<%sサイトの外部リスナー>:9094" % site
    r = os.environ.get("SITE_%s_REGISTRY" % site, "") or "http://<%sサイトのApicurio Registry>" % site
    return dict(site=site, bootstrap=b, registry=r.rstrip("/"), discovered=bool(os.environ.get("SITE_%s_BOOTSTRAP" % site)))


PY = '''# pip install confluent-kafka fastavro requests
from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import SerializationContext, MessageField

registry = SchemaRegistryClient({"url": "@CCOMPAT@"})   # Apicurio の Confluent 互換 API
deser = AvroDeserializer(registry)                       # Avro のスキーマは Registry から自動取得

consumer = Consumer({
    "bootstrap.servers": "@BOOT@",
    "group.id": "@GROUP@",
    "auto.offset.reset": "latest",   # 過去から読むときは earliest
})
consumer.subscribe(["@TOPIC@"])
try:
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            raise Exception(msg.error())
        value = deser(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
        print(msg.partition(), msg.offset(), value)
finally:
    consumer.close()
'''

JAVA = '''// 依存: org.apache.kafka:kafka-clients, io.apicurio:apicurio-registry-serdes-avro-serde (2.6.x)
import java.time.Duration;
import java.util.List;
import java.util.Properties;
import org.apache.avro.generic.GenericRecord;
import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.serialization.StringDeserializer;

public class Sample {
    public static void main(String[] args) {
        Properties p = new Properties();
        p.put("bootstrap.servers", "@BOOT@");
        p.put("group.id", "@GROUP@");
        p.put("auto.offset.reset", "latest");
        p.put("key.deserializer", StringDeserializer.class.getName());
        p.put("value.deserializer", "io.apicurio.registry.serde.avro.AvroKafkaDeserializer");
        p.put("apicurio.registry.url", "@REG@/apis/registry/v2");
        p.put("apicurio.registry.headers.enabled", "false");   // ペイロード先頭の ID でスキーマを解決
        p.put("apicurio.registry.id-handler", "io.apicurio.registry.serde.Default4ByteIdHandler");
        p.put("apicurio.registry.use-id", "contentId");

        try (KafkaConsumer<String, GenericRecord> c = new KafkaConsumer<>(p)) {
            c.subscribe(List.of("@TOPIC@"));
            while (true) {
                for (ConsumerRecord<String, GenericRecord> r : c.poll(Duration.ofSeconds(1))) {
                    System.out.println(r.partition() + " " + r.offset() + " " + r.value());
                }
            }
        }
    }
}
'''

JS = '''// npm i kafkajs @kafkajs/confluent-schema-registry
const { Kafka } = require("kafkajs");
const { SchemaRegistry } = require("@kafkajs/confluent-schema-registry");

const kafka = new Kafka({
  brokers: ["@BOOT@"],
});
const registry = new SchemaRegistry({ host: "@CCOMPAT@" });   // Apicurio の Confluent 互換 API

(async () => {
  const consumer = kafka.consumer({ groupId: "@GROUP@" });
  await consumer.connect();
  await consumer.subscribe({ topic: "@TOPIC@", fromBeginning: false });
  await consumer.run({
    eachMessage: async ({ partition, message }) => {
      const value = await registry.decode(message.value);   // Avro をデコード
      console.log(partition, message.offset, JSON.stringify(value));
    },
  });
})();
'''

CLI = '''# Kafka 付属 CLI (先頭から 5 件を表示)。外部リスナーは認証なしの PLAINTEXT
bin/kafka-console-consumer.sh --bootstrap-server @BOOT@ --topic @TOPIC@ \\
  --from-beginning --max-messages 5 --property print.timestamp=true --property print.partition=true
# (Avro はバイナリのため、中身を読むときは Python / Java / JavaScript を使う)
'''

CURL = '''# スキーマ (Apicurio Registry) を取得する。認証なし
curl -s "@REG@/apis/registry/v2/search/artifacts?limit=50" | python3 -m json.tool | grep '"id"'
# 特定のスキーマ本体 (artifactId は上の一覧から。例: order-events-value)
curl -s @REG@/apis/registry/v2/groups/default/artifacts/<artifactId>
'''


def _fill(tpl, **kw):
    for k, v in kw.items():
        tpl = tpl.replace("@%s@" % k, v)
    return tpl


def codes(topic, info):
    s = info["site"]
    kw = dict(BOOT=info["bootstrap"], REG=info["registry"], CCOMPAT=info["registry"] + "/apis/ccompat/v7", TOPIC=topic, GROUP="my-" + re.sub(r"[^a-z0-9]+", "-", topic.lower()).strip("-"))
    head = "# 対象: %sサイト (%s)\n# 外部リスナーは認証なしの PLAINTEXT です (社内/ワークショップ環境向け)。\n" % (s, info["bootstrap"])
    cm = lambda t: _fill(t, **kw)
    return dict(python=head + cm(PY), java=head + cm(JAVA), javascript=head + cm(JS), cli=head + cm(CLI), curl=cm(CURL))


def samples_for(DEF, product):
    out = []
    for t in product.get("outputs", []):
        info = site_info(site_of(DEF, t))
        out.append(dict(topic=t, **info, codes=codes(t, info)))
    return out


# ---------------- ライブサンプリング ----------------
_CREDS = lambda: os.environ.get("KAFKA_SITE_CREDS_DIR", "/etc/kafka-sites")
_cache = {}
_schemas = {}


def _read(name):
    try:
        return open(os.path.join(_CREDS(), name)).read().strip()
    except Exception:
        return ""


def _m(v):
    if not isinstance(v, str) or not v:
        return v
    return v[0] + "*" * min(len(v) - 1, 6)


def _mask(o):
    if isinstance(o, dict):
        return {k: (_m(v) if isinstance(k, str) and _PII.search(k) else _mask(v)) for k, v in o.items()}
    if isinstance(o, list):
        return [_mask(x) for x in o]
    return o


def _schema(registry, sid):
    k = (registry, sid)
    if k in _schemas:
        return _schemas[k]
    last = None
    for path in ("ids/contentIds/%d", "ids/globalIds/%d"):
        try:
            with urllib.request.urlopen("%s/apis/registry/v2/%s" % (registry, path % sid), timeout=5) as r:
                _schemas[k] = json.loads(r.read())
                return _schemas[k]
        except Exception as e:
            last = e
    raise RuntimeError("スキーマ ID %d を取得できません: %s" % (sid, last))


def _decode(registry, raw):
    if raw is None:
        return None
    if len(raw) > 5 and raw[0] == 0:
        import fastavro
        sc = fastavro.parse_schema(_schema(registry, int.from_bytes(raw[1:5], "big")))
        return fastavro.schemaless_reader(io.BytesIO(raw[5:]), sc)
    try:
        return json.loads(raw)
    except Exception:
        return raw.decode("utf-8", "replace")


def live_sample(DEF, topic, n=5):
    n = max(1, min(int(n), 20))
    site = site_of(DEF, topic)
    s = site.lower()
    info = site_info(site)
    if not info["discovered"]:
        return dict(ok=False, error="%sサイトの Kafka 接続先が未検出です (Console を再デプロイしてください)" % site)
    key = (topic, n)
    if key in _cache and time.time() - _cache[key][0] < 3:
        return _cache[key][1]
    try:
        from confluent_kafka import Consumer, TopicPartition
    except ImportError:
        return dict(ok=False, error="confluent-kafka が未導入です (Console を再ビルドしてください)")
    conf = {"bootstrap.servers": info["bootstrap"], "security.protocol": "PLAINTEXT", "group.id": "datamesh-console-sampler",
            "enable.auto.commit": False, "session.timeout.ms": 10000}
    c = Consumer(conf)
    try:
        tm = c.list_topics(topic, timeout=8).topics.get(topic)
        if tm is None or tm.error is not None:
            return dict(ok=False, error="トピック %s が %sサイトにありません" % (topic, site))
        tps = []
        for p in tm.partitions:
            lo, hi = c.get_watermark_offsets(TopicPartition(topic, p), timeout=5)
            if hi > lo:
                tps.append(TopicPartition(topic, p, max(lo, hi - n)))
        if not tps:
            return dict(ok=True, topic=topic, site=site, records=[], note="トピックは空です")
        c.assign(tps)
        recs, deadline = [], time.time() + 8
        want = sum(1 for _ in tps) * n
        while time.time() < deadline and len(recs) < want:
            m = c.poll(0.5)
            if m is None:
                if recs:
                    break
                continue
            if m.error():
                continue
            recs.append(m)
        recs.sort(key=lambda m: m.timestamp()[1] or 0, reverse=True)
        out = []
        for m in recs[:n]:
            try:
                v = _mask(_decode(info["registry"], m.value()))
            except Exception as e:
                v = {"_decode_error": str(e)}
            out.append(dict(partition=m.partition(), offset=m.offset(), timestamp=m.timestamp()[1],
                            key=(m.key().decode("utf-8", "replace") if m.key() else None), value=v))
        res = dict(ok=True, topic=topic, site=site, bootstrap=info["bootstrap"], sampled_at=int(time.time() * 1000),
                   records=json.loads(json.dumps(out, default=str)), masked="個人情報の項目は一部伏せています")
        _cache[key] = (time.time(), res)
        return res
    except Exception as e:
        return dict(ok=False, error="サンプリングに失敗: %s" % e)
    finally:
        try:
            c.close()
        except Exception:
            pass
