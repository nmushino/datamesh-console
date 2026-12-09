# OpsManager (Datamesh Console の運用画面)

Dataproduct の「Kafka → Flink → Kafka/Schema → Iceberg → Trino」の流れと、基盤 OSS の状態を 1 画面で見る単独 Web アプリ。
標準ライブラリのみの Python (3.9+)。

```bash
python3 app.py                       # モックデータ (http://localhost:8088)
FLINK_URL=http://dataproducts-flink-rest:8081 \
APICURIO_URL=http://droneshop-apicurioregistry-kafkasql-service:8080 \
LAKEKEEPER_URL=http://dataproducts-lakekeeper:8181 \
TRINO_URL=http://trino:8080 MINIO_URL=http://minio:9000 \
KAFKA_BOOTSTRAP=shop-cluster-kafka-bootstrap:9092 \
python3 app.py                       # ライブ (Kafka は `pip install kafka-python` が必要)
```
ローカルから叩く場合は `oc port-forward` か Route の URL を渡す。`MOCK=1` で強制モック、`STALE_SEC` (既定 900) で鮮度切れの閾値。

- 定義: `products.json` (Dataproduct ごとの Flink ジョブ名・トピック・スキーマ・Iceberg・Trino)。新プロダクトはここに足す。
- 判定: Flink ジョブが RUNNING か / 出力トピックが空・鮮度切れでないか / Apicurio にスキーマがあるか。
- Iceberg・Trino は基盤の疎通のみ (テーブル単位の状態は未実装)。
