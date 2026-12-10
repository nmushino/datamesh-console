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

## API 変更イベントの受け口 (`POST /api/watch/api-change`)

CI (Tekton `api-change-detection`) が OpenAPI / マイグレーションの変更を検知して送るイベントを、承認待ちの提案 (`kind: api_change`) にする。
認証は他の書き込み API と同じ `X-Console-Token` (`APPS_API_TOKEN`)。提案を作るだけで、反映は承認後にチャットボット (承認制) で行う。

- `changeType`: `breaking` / `compatible` / `initial` / `detect-failed` (`none` は提案にしない)
- 同じ (アプリ, コミット) は 1 件にまとめる。処理済みの提案は上書きしない
- `review.risk` (high/medium/low) と `review.auto_checks` を付ける。チャットへの依頼文には、仕様書由来の自由記述を入れない (プロンプトインジェクション対策)

### 承認の記録と指標

`api_change` の承認は、チェックリスト 5 項目 (`technical` / `semantic` / `safety` / `impact` / `evidence`) がすべて `true` でないと 400 になる (検知失敗は対象外)。
承認・却下のたびに、提案の `decision` に次を残す: 結果、チェック結果、チェックリストの版 (`watch.CHECKLIST_VERSION`)、却下理由、承認者 (oauth-proxy の `X-Forwarded-Email` / `X-Forwarded-User`)、承認までの秒数、リスク。
`GET /api/proposals/metrics` で、種類ごとの承認率と承認までの時間 (中央値) を取れる。自動承認へ広げる根拠として使う。
チェック項目を変えるときは、`watch.CHECKLIST_IDS` と `console.html` の `REVIEW_ITEMS` / `REVIEW_IDS` を同じ順序で直し、版を上げる。

### AI の再解析と一致率

`api_change` の提案は `needs_llm` で作られ、`agent/watcher` (`WATCHER_USE_LLM=1`) が差分から意味の変更候補を作り、`POST /api/watch/api-change/enrich` で書き込む (`summary` / `semantic_changes[{field, change, definition, term}]` / `risk_notes` / `note`)。
- 書き込みは 1 回だけ (再送で、人が見始めた内容を差し替えない)。値は型・長さ・語彙を絞って保存する (仕様書由来の文字列が入りうるため)。
- 画面では、要約・定義・対応する用語を直し、不要な項目は「採用」を外して承認できる。承認時の最終内容は `final` として送られ、`decision.llm` に `unchanged` / `edited` (直した件数) / `rejected` と最終内容を残す。
- `GET /api/proposals/metrics` の `match_rate` は「AI の提案が修正なしで承認された割合」(`llm_unchanged / llm_decided`)。承認率とは別の指標で、自動承認へ広げる判断には `match_rate` を使う。
