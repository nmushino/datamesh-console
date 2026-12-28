# Datamesh Console

![Data Mesh Console: 業務がデータになり、つながり、知能になる](docs/images/datamesh-hero.svg)

**データカタログ ・ 利用する ・ ガバナンスを実現する**

データメッシュの入口となる単独 Web アプリ。`/console` がデータプロダクトのカタログと承認の画面 (Datamesh Console)、`/opsmanager` が Dataproduct の「Kafka → Flink → Kafka/Schema → Iceberg → Trino」の流れと基盤 OSS の状態を 1 画面で見る運用画面 (OpsManager)。
**画面の使いかたは、[操作マニュアル](docs/operation-manual.md)** を見てください。
標準ライブラリのみの Python (3.9+)。デプロイは `quarkusdroneshop-ansible/script/datamesh-console.sh deploy`。テストは `python3 -m pytest tests`。

## 画面

手元のモックデータで撮影した画面です。

OpenMetadata と Developer Hub の URL がどちらも未設定のときは、データプロダクトとデータメッシュの図は空になります。内蔵の台帳を表示して試すときは、`SAMPLE_CATALOG=1` を付けて起動します。

| データプロダクト | ドメイン |
|---|---|
| ![データプロダクトの一覧](docs/images/console-products.jpg) | ![ドメインごとの状況](docs/images/console-domains.jpg) |
| **データ品質** | **OpsManager (基盤の稼働状況)** |
| ![データ品質の内訳](docs/images/console-quality.jpg) | ![OpsManager の基盤の状況](docs/images/console-opsmanager.jpg) |

データメッシュの画面では、箱にマウスを乗せると、直接つながる相手と線だけを強調します。

![データメッシュで Order Events につながる相手を強調した様子](docs/images/console-mesh.jpg)

## 画面と主なモジュール

左メニュー: データプロダクト / データメッシュ / ドメイン / インサイト / データガバナンス / データ品質 / アラート / 変更検知 / 自律改善 KPI / インシデント / 監査ログ / AI チャット。

| モジュール | 役割 |
|---|---|
| `app.py` / `static/console.html` | HTTP サーバーと画面。提案 (承認待ち) の作成・承認・却下 |
| `watch.py` | CI・エージェントからのイベントの受け口と、提案の作成 |
| `ledger.py` / `connection_check.py` | 接続台帳 (アプリのソースから読んだ接続と、`products.json` の宣言とのずれ) と、新しいアプリの接続先の検査 (読み取り専用) |
| `glossary.py` / `autoapprove.py` | OpenMetadata の用語集とデータプロダクトの突き合わせ。`calculatedFrom` の自動承認 |
| `impact.py` | 影響分析 (Topic・プロダクト・アプリ・用語から下流/上流をたどる。決定論) |
| `samples.py` | 出力ポートの取得サンプルコードの生成とライブサンプリング。商品詳細の「入力ポート」「出力ポート」に対応 |
| `jsonld.py` | カタログの JSON-LD 出力 (ODS L4 Metadata Exchange 向け。`docs/ods-mapping.md`) |
| `analyzer.py` | Quarkus アプリのソースから接続などの事実を機械的に抜き出す |
| `onboarding.py` / `pr_draft.py` / `passthrough.py` / `pipeline_run.py` | Topic のデータプロダクト化 (下記) |
| `schema_compat.py` / `knowledge.py` / `feedback.py` | スキーマの互換性判定、過去事例の検索、FeedbackEvent と KPI |

```bash
SAMPLE_CATALOG=1 python3 app.py      # モックデータ (http://localhost:8088)
FLINK_URL=http://dataproducts-flink-rest:8081 \
APICURIO_URL=http://droneshop-apicurioregistry-kafkasql-service:8080 \
LAKEKEEPER_URL=http://dataproducts-lakekeeper:8181 \
TRINO_URL=http://trino:8080 MINIO_URL=http://minio:9000 \
KAFKA_BOOTSTRAP=shop-cluster-kafka-bootstrap:9092 \
python3 app.py                       # ライブ (Kafka は `pip install kafka-python` が必要)
```
ローカルから叩く場合は `oc port-forward` か Route の URL を渡す。`MOCK=1` で強制モック、`STALE_SEC` (既定 900) で鮮度切れの閾値。

- 定義: `products.json` (Dataproduct ごとの Flink ジョブ名・トピック・スキーマ・Iceberg・Trino)。新プロダクトはここに足す。
- 工場デモの8プロダクト (部品カタログ、部品在庫、納期見込み、生産計画、生産実績、工程の進み具合、設備の状態、倉庫の在庫) は、アプリがトピックに直接発行し、Flink ジョブはありません。ドメインは Production Control と Manufacturing です。
- 判定: Flink ジョブが RUNNING か / 出力トピックが空・鮮度切れでないか / Apicurio にスキーマがあるか。
- Iceberg・Trino は基盤の疎通のみ (テーブル単位の状態は未実装)。

## ログインと画面の表示

- Console の利用にはログインが必要です (client `datamesh-console`)。管理者と利用者で、使える機能が分かれます。
- ヘッダーの JA｜EN で、日本語と英語を切り替えます。
- データメッシュの地図は `#/plot` です。スイムレーンとブロックの 2 つの表示があります。ドラッグした位置と帯の順はサーバーに保存し、全員で共通です (保存は管理者のみ)。
- 利用申請は、変更検知で管理者が承認します。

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

### 用語の関係 (calculatedFrom) の自動承認 (既定はオフ)
`POST /api/glossary/relations/propose` で作った提案のうち、**Flink SQL の読み取り (`lineage.json`) から決まる `calculatedFrom` だけ**を、自動で承認できる (`autoapprove.py`)。
説明文からの推測 (`partOf` / `relatedTo`) は対象外で、人が文を読んで承認する。承認率は「用語の関係」全体で数えられるため、規則で決まるものと推測を混ぜた数字になる。
- 有効にする: 環境変数 `AUTO_APPROVE=glossary_calculated_from` (既定は空 = 動かない)。
- 上限: `AUTO_APPROVE_MAX_RUN` (1 回、既定 10)、`AUTO_APPROVE_MAX_DAY` (24 時間、既定 30)。超えた分は、人の承認待ちのまま。
- 対象は、その呼び出しで**新しく作られた提案**だけ。却下済み・承認済み・以前から開いているものは触らない。
- 先に OpenMetadata へ書き、成功したら承認にする。書き込みが失敗したら止めて、残りは、人の承認待ちのまま。
- 承認者は `auto` (記録の `decision.by`、`decision.auto=true`)。承認の記録から、人の承認と、区別できる。

チェック項目を変えるときは、`watch.CHECKLIST_IDS` と `console.html` の `REVIEW_ITEMS` / `REVIEW_IDS` を同じ順序で直し、版を上げる。

### AI の再解析と一致率

`api_change` の提案は `needs_llm` で作られ、`agent/watcher` (`WATCHER_USE_LLM=1`) が差分から意味の変更候補を作り、`POST /api/watch/api-change/enrich` で書き込む (`summary` / `semantic_changes[{field, change, definition, term}]` / `risk_notes` / `note`)。
- 書き込みは 1 回だけ (再送で、人が見始めた内容を差し替えない)。値は型・長さ・語彙を絞って保存する (仕様書由来の文字列が入りうるため)。
- 画面では、要約・定義・対応する用語を直し、不要な項目は「採用」を外して承認できる。承認時の最終内容は `final` として送られ、`decision.llm` に `unchanged` / `edited` (直した件数) / `rejected` と最終内容を残す。
- `GET /api/proposals/metrics` の `match_rate` は「AI の提案が修正なしで承認された割合」(`llm_unchanged / llm_decided`)。承認率とは別の指標で、自動承認へ広げる判断には `match_rate` を使う。

## FeedbackEvent とガードレール昇格 (`feedback.py`)

繰り返すミスを「AI へのお願い」ではなく、CI ポリシー・テンプレート・エージェント出力仕様のルールに昇格させるための記録と起票。

- 記録: `POST /api/watch/feedback` (`X-Console-Token`)。CI の検証ゲート失敗などを送る。必須は `category` (`ci_gate_failure` / `pr_review_diff` / `review_rejected` / `llm_edited` / `ops_incident`) と `ruleOrGateId`。任意は `domain` `dataProduct` `prNumber` `severity` `summary` `artifactRef` `promoteTo` (`ci_policy` / `template` / `agent_spec`)。
- 自動記録: 提案の却下と、AI の提案を人が直した/却下した承認は、`decision` から FeedbackEvent を自動で作る (`REVIEW-REJECTED-<kind>` / `LLM-EDITED-<kind>`)。
- 昇格候補: 同じ `ruleOrGateId` が `PROMO_WINDOW_DAYS` (既定 30) 日以内に `PROMO_THRESHOLD` (既定 3) 回以上起きると、承認待ちの提案 `rule_promotion` を 1 件作る。承認 = 「ルール変更の PR を作ってよい」で、ポリシーは自動では書き換えない。承認するとそのルールの過去イベントは `promotedToRule: true` になる。
- 参照: `GET /api/feedback` (件数、ルール別、再発率 `recurring_issue_rate`、昇格候補、直近のイベント)。保存先は `FEEDBACK_FILE` (既定 `/data/feedback.json`)。
- 実データ・PII の生値は受け取らない。要約は 300 文字まで、ID は英数字と `. _ : -` のみ。

## 自律改善の KPI (`GET /api/kpi?weeks=8`、画面は「自律改善 KPI」)

7 日ごとの窓 (直近 N 週、既定 8・最大 26) で、FeedbackEvent と提案の承認記録から集計する。分母が 0 の指標は `null` (画面は「データ不足」)。

| 指標 | 定義 | 備考 |
|---|---|---|
| `recurring_issue_rate` | 窓内で 2 回以上起きたルールの件数 / 全 FeedbackEvent | 下がるほど良い |
| `llm_match_rate` | AI の提案が修正なしで承認された割合 | 上がるほど良い |
| `llm_avg_edits` | AI の提案 1 件あたり、人が直した件数の平均 | **近似** (人間の修正量) |
| `detect_ci_success_rate` | API 変更の検知 CI が成功した割合 | **近似**。エージェントの PR の初回 CI 通過率ではない |
| `median_decision_seconds` | 提案から承認・却下までの中央値 | **近似**。データプロダクト化のリードタイムではない |

エージェントが PR を作るところ・Topic オンボーディングのリードタイムの正式な指標は、まだ測っていないので、`not_measured` に書いて、出していない。

## 既存 Kafka Topic のデータプロダクト化 (`onboarding.py`)

既存の Topic を、データプロダクトとして公開する依頼を受け、承認待ちの提案 `topic_onboarding` にする。承認 = 「下書き (Draft) の PR を作ってよい」。Topic・ACL・OpenMetadata への反映は、PR のマージ後に、権限を分けた CD が行う。

- 受け口: `POST /api/watch/topic-onboarding` (`X-Console-Token`。Developer Hub・CI 用)。画面の「既存の Kafka Topic をデータプロダクトにする」フォームは `POST /api/topic-onboarding` (提案を作るだけ。`/api/analyze` と同じ扱い)。
- 確定値は、検証して受け取る。AI に決めさせない: `name` `domain` (既存のドメインのみ) `owner` `visibility` (`internal` / `internal-restricted` / `confidential`) `purpose` `site` (A/B/C) `source_topic` `output_topic` (既定 `dataproduct-<name>`) `compatibility_mode` (`BACKWARD` / `FORWARD` / `FULL`)。任意: `contains_pii` (`no` / `yes` / `unknown`) `existing_consumers` `sla` `masked_sample_ref`。
- 機械で確かめる項目 (`review.auto_checks`): 元の Topic が存在するか・スキーマ (Apicurio) があるか・名前と出力 Topic が未使用か (取得できなかったものは「未確認」)。
- リスク: 既存の利用者がいる / PII が不明か「あり」 / 名前の衝突 / 元の Topic が無い → `high`。確認できない項目がある → `medium`。
- PR の下書き (`pr_draft`): `onboarding/<name>/` に `data-product.yaml`・`mappings/*.yaml`・`README.md`。項目の対応・PII・SLA・既存の利用者の扱いは、雛形のまま「人が決める点」として残す (仮定で埋めない)。
- 同じ名前の未処理の依頼は、最新の内容に更新する。却下・承認済みでも、直して出し直せる。

### Rego の雛形の検証

`pr_draft.py` が作る Rego (`policy/<slug>.rego` と `_test.rego`) は、`opa check --v1-compatible` と `opa test --v1-compatible` が通ることを確認している (OPA 1.23.3)。
パッケージ名は、数字始まりや予約語 (`null` / `true`) を避けるため、必ず `g_` を付ける。規則名は、Rego の文字列に入れる前に、引用符・バックスラッシュ・改行をエスケープする。
`OPA_BIN=/path/to/opa python3 -m pytest tests` で、`opa` による検証も走る (`opa` が無いときは、その 1 件だけ飛ばす)。

## スキーマの互換性チェック (`schema_compat.py`)

承認する人の材料として、Avro スキーマの互換性を、決定論で判定する (AI は使わない)。

- 判定: `BACKWARD` (新しいスキーマで古いデータを読める) / `FORWARD` / `FULL`。Avro の解決規則 (既定値のない項目の追加・型の昇格・union・enum・名前付き型の参照・ネスト) に従う。対応しない構造は「判定できません」として返し、互換と言い切らない。
- 取得: Apicurio v2 API から、最新と 1 つ前のバージョン、適用中の互換性ルール (成果物 → 全体) を取る。Registry に届かないときは、失敗にせず「未確認」にする。
- 使う場所:
  - `topic_onboarding` の提案: 元のスキーマの項目 (PII の疑いは、項目名からの推定)・Registry のルールが依頼の互換性と同じか・直近の変更が互換か、その Topic を読んでいる既存のデータプロダクト・アプリ (自動検出)。非互換・ルール不一致・既存の利用者がいると、リスクは `high`。
  - `schema_changed` の提案 (Apicurio のスキーマ更新の検知): 1 つ前 → 最新の互換性を付ける。

## 過去事例の検索 (`knowledge.py`)

承認・却下・解消した提案の記録から、いまの提案に似た過去の判断を探す (決定論。AI は使わない)。

- 承認待ちの提案には、「似た過去の判断」(最大 3 件) が付く。近さは、同じ種類・同じ対象 (artifact / topic / アプリ名)・同じサイト・文面 (文字 2-gram) の重なり。理由 (`why`) も出す。同じ対象で承認と却下が混在しているときは、そう表示する。
- 変更検知の画面の検索ボックス / `GET /api/cases?q=<語 (空白区切り)>&kind=<種類>`: 題・詳細・理由・対象に、語がすべて含まれる過去の判断を、新しい順に返す。
- 出すのは、結果・理由 (人が書いた短文)・日時・リスクだけ。判断した人の名前は出さない。画面に表示するだけで、チャットのプロンプトには入れない (プロンプト注入の防止)。
- 記録 (`decision.reason`) が空だと、役に立たない。却下・承認の理由を書く運用にすると、効果が上がる。

## 依頼の受け口の制限

認証なしの `/api/topic-onboarding` (と、同じ処理のトークン付きの `/api/watch/topic-onboarding`) には、次の制限があります。

- 本文は 20,000 バイトまで。超えると 413。
- 同じ接続元は 1 分に 10 回、全体では 1 分に 30 回まで。超えると 429 (窓が過ぎれば戻る)。
- 未処理 (open) の依頼が 30 件に達したら、新しい名前の依頼は断る。同じ名前の依頼は、最新の内容に更新できる。承認か却下で減らすと、また受け付ける。

## 検証用のデータの扱い

`dataProduct` が `-e2e-test` で終わる FeedbackEvent は、記録はしますが、ガードレール昇格の件数には数えません。実機の検証で起きた失敗が、昇格の候補になるのを防ぐためです。


## コミットと検査 (パイプライン) — 段階 1

Developer Hub のテンプレートは、依頼を Console に出したあと、PR ではなく、ブランチ `dataproduct/<名前>` にコミットします (`main` には書きません)。
コミットしたら、Console の `POST /api/topic-onboarding/<id>/committed` (`{"sha": "<40 桁>"}`) を呼びます。Console は、検査用の Tekton Pipeline `validate-dataproduct-onboarding` を起動します。

- 検査 (`datamesh-dataproducts/tests/check_onboarding.py`): 変更が `onboarding/<名前>/` だけに収まる・`data-product.yaml` が依頼と一致し形式に合う・認証情報や個人情報らしい値がない・Registry にスキーマがあり互換性ルールが依頼と同じ・既存のデータプロダクトの検査 (A〜L) が通る。PII 未確認と SLA 未設定は、止めずに警告にする (人が決める点)。検査のコードは、ブランチではなく `main` から取る。
- 結果は、15 秒ごとに取り込み、承認の画面の「パイプラインの検査」に出る。検査したコミットと、Developer Hub が伝えたコミットが違えば、そう表示する。取り込んだ PipelineRun は消す (PVC を残さない)。
- 起動できるのは、未処理の依頼だけ。1 件につき、同時に 1 回・合計 5 回まで。依頼の内容を変えて出し直すと、前の結果は「古い」になる。
- 承認の条件と、承認後の Sync は、後述の「承認の条件と、サイト側が読む API」「main への取り込み」。
- 権限: `deploy/cicd/pipeline-access.yaml` (PipelineRun の作成・取得・一覧・削除だけ)。DH の `quarkusdroneshop-cicd` に、別に適用する。


## 全項目コピーの配備物の生成 (段階 2-1)

依頼の元の Topic が、Avro (Confluent 形式) で、Registry に `<topic>-value` がある場合だけ、承認で Sync できる配備物を生成します (`passthrough.py`)。AI は使わず、決定的に作ります。
- 作るもの: `dataproduct/dataproduct-<名前>/` の `schema/<名前>.avsc`・`flink/<名前>-copy.sql` (全項目コピー)・`deploy/topics.yaml` (出力 KafkaTopic)、と、`gen_deploy.py` (datamesh-dataproducts/release の複製) が作る `kustomization.yaml`・`deploy/jobs.yaml`・`sites/<site>/<名前>/`・Application。
- 変換・マスキング・項目の絞り込みは、しない。元のキーは引き継がない (出力のキーは null)。読み始めは group-offsets。
- 作れないとき (JSON の Topic の可能性・対応外の Avro の型・列名に使えない名前) は、理由を出して、定義と雛形だけを出す。
- 検査のパイプラインが、生成物を、`main` の生成器の出力と比べ、既存の検査 (A〜L) にかける。`gen_deploy.py` を元から複製し直したら、`tests/test_passthrough.py` が、隣のリポジトリとの一致を確かめる。


## 承認の条件と、サイト側が読む API (段階 2-2)

Topic オンボーディングの依頼を承認する (`POST /api/proposals/<id>/approve`) と、「検査したコミットを、Sync してよい」という記録 (`approval`) が残ります。承認できる条件 (`onboarding.approval_gate`):
- 承認する人が、PII の有無 (含む / 含まない) を選ぶ (依頼者の申告とは別)。未選択は、承認できない。
- 検査のパイプラインが完了し、止める項目が無く、検査したコミットが、Developer Hub が伝えたコミットと同じ。
- 「含む」の全項目コピーは、承認できない (個人情報が、そのまま出力 Topic に流れる)。
- 「含まない」でも、PII らしい項目名があれば、判断の理由 (5 文字以上) が要る。

サイト側のリリース用 (どちらも `X-Console-Token` 必須):
- `GET /api/onboarding/approved?site=A|B|C` — 承認済みで、Sync してよく、まだ報告の無い依頼 (`name`・`branch`・`commit`・`pii`・`approved_at`)。承認者の名前は出さない。
- `POST /api/onboarding/<id>/released` — `{"status": "synced|failed|blocked", "message": "..."}`。報告のあった依頼は、一覧から外れる (自動のやり直しは、しない)。

## main への取り込み (段階 2-5)

Sync 済みの依頼 (`release.status=synced`) は、変更検知の画面の「main へのマージ待ち」に出ます (Sync からの日数つき。7 日以上は警告)。人が、GitHub で、ブランチを `main` に**マージコミット**で取り込みます (squash は、承認したコミットが main から辿れなくなるため、使いません)。サイト側の CronJob が、取り込みを検出して、Application を `main` に付け替え、`POST /api/onboarding/<id>/released` に `merged` を報告します (`release.status=merged`)。
