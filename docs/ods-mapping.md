# ODS (Open Data Spaces) と datamesh-console の対応表

調査日: 2026-12-22
根拠: IPA の ODS ページ、ODP の英語版の詳細仕様 (L2 / L3 / L4 / P1)、GitHub `open-dataspaces` の各 README、datamesh-console の README と `app.py` のルート。
ODS 側は要約経由で読んだ。API 仕様 (Binding) の本文、ODS-RAM V2 の 03-layers / 05-protocols、Data 層 (L1)、Logging / Monitoring / Notifier は未読。

## 1. 一言で

| | ODS | datamesh-console |
|---|---|---|
| 役割 | 組織をまたぐデータ流通の仕様 (ODP) と参照実装 | 1 組織内のデータプロダクトの運用・変更承認 |
| 通信 | REST / SPARQL。イベントは RabbitMQ (AMQP)・MQTT | Kafka / Flink / Iceberg / Trino |
| 認証・認可 | Keycloak (OIDC) + OpenFGA (ReBAC)、Spring Cloud Gateway | `X-Console-Token`、oauth-proxy の承認者記録 |
| 意味 | RDF / JSON-LD / SAMM、SPARQL | Avro (Apicurio)、用語の紐づけ (提案内) |
| ライセンス | 参照実装は MIT。ODP は CC BY 4.0 | リポジトリの LICENSE |

## 2. レイヤ別の対応

凡例: ◎ ほぼ同等 / ○ 部分的 / △ 近い要素のみ / × なし

| ODS の要素 | ODS の中身 | console の対応 | 判定 | 差分と、取り込むなら |
|---|---|---|---|---|
| **L1 Data** (Data Trust / Trustworthiness & Quality) | データの信頼性・品質の評価。**未読** | スキーマ互換性判定 (`schema_compat.py`)、鮮度・空トピック検査、PII / 認証情報の混入検査 | △ | 品質の観点は console の検査が近い。ODS の評価項目は仕様を読んでから対応づける |
| **L2 Transaction** (L2-dp-webapi) | Spring Cloud Gateway でルート登録 → API キー・JWT・OpenFGA で検証 → 業界サービスへ転送。4 種の転送 (Web API / ストリーム / ファイル / メディア) を定義。最小実装は Web API のみ | なし。データは Kafka と Trino で直接配る | × | ストリーム転送の ODS 実装は読んだ範囲に無い。Kafka をそのまま公開する想定は無く、REST 化するアダプタが要る |
| **L3 Identity & Trust** (L3-identity-component) | オペレーター・ユーザ・クライアント・API キーの管理、OIDC (認可コード + PKCE、クライアント資格情報)、JWT、PAP/PDP/PEP、ReBAC、他データスペースとの連合 | 固定トークン (`APPS_API_TOKEN`)、oauth-proxy 経由の承認者の記録 | △ | 人の識別はあるが、提供者 ID・クライアント管理・要求ごとの認可は無い。Keycloak 化と OpenFGA が最大の差 |
| **L4 Metadata Exchange** | `sparqlQuery` / `patchNotify`。JSON-LD (`ods:DomainApp` 等)、SAMM で仕様記述、RDF Patch 同期 | `products.json`、`/api/asyncapi/*`、`/api/catalog`、OpenMetadata 連携 | △ | 目的は近いが形式が違う (JSON と AsyncAPI 対 RDF)。`products.json` から JSON-LD を出す変換で橋渡しできる |
| **L4 Discovery & Search** (Discovery Service / Finder) | `findDiscoveryService` → `findResource`。`register` (TTL・キープアライブ付き)、`find` (属性・キーワード・地理空間) | `/api/catalog`、`/api/cases` (過去の判断の検索) | △ | console の検索は組織内の承認記録と自前カタログ。他組織の発見と登録の仕組みは無い |
| **L4 Crawler Service** | 他ドメインの SPARQL から RDF を収集・キャッシュ (Fuseki)。AMQP で差分受信、MQTT で通知 | `watch.py` の k8s・Apicurio の変更検知 | △ | 対象は自組織の基盤のみ。他組織を巡回する機能は無い |
| **Complementary: Heuristic Contracting (P1)** | 利用条件の定義・合意の IF。**仕様は 2026 年度公開予定で本文は空** | `topic_onboarding` で `visibility` / `purpose` / `owner` / `sla` を承認 | △ | 承認は組織内の意思決定で、事業者間の合意ではない。ODS 側が未確定なので急がない |
| **Complementary: Clearing & Payment** (DCS-Payment) | 利用料モデル、取引資格、データ交換状態、請求・支払予定。FastAPI + PostgreSQL | なし | × | 課金が要るときだけ検討。Kafka 利用量との対応は未設計 |
| **Common: Logging / Monitoring / Notifier** | L2 のログを Fluentd 経由で S3 互換へ。**詳細は未読** | `/api/status`、`/api/ops-summary`、Flink・Kafka・Iceberg・Trino の各状態画面 | ◎ (監視) | 監視は console が厚い。ODS の Logging は課金突合用で目的が違う |
| **利用制御 (IUC の「U」)** | 「誰が・何の目的で」。ただし ODP に専用の利用制約仕様は**見当たらない**。認可 (L3) のみ | `visibility` (`internal` 等) をメタデータに持つが、強制はしない | × | 両者とも弱い。ODS 側も未整備のため、差は小さい |
| **SDK for Semantics** | SAMM / RDF でサービス定義 → Discovery Service に登録。Python (Flask)、CLI で TTL 検証 | `onboarding.py` / `pr_draft.py` が `data-product.yaml` を作る | ○ | 入力は似る (名前・所有者・スキーマ)。出力を SAMM / JSON-LD にも出せるようにする案 |
| **SDK for Onboarding** (docker-compose) | L2・L3・Fluentd・Mockoon・Payment を一括起動。検証済み v1.0.0 | Tekton と ArgoCD (`deploy/`) | △ | ODS を試すなら、まずこれを動かすのが早い |

## 3. console にあって ODS に無いもの

| console の機能 | 実装 | ODS 側 |
|---|---|---|
| 基盤の状態の統合画面 (Kafka / Flink / Apicurio / Iceberg / Trino / MinIO / Skupper / Debezium / PostgreSQL) | `app.py` の `/api/status` ほか | なし |
| Avro 互換性判定 (BACKWARD / FORWARD / FULL) と既存の利用者の自動検出 | `schema_compat.py` | なし (Metadata の互換性は未規定) |
| API 変更の検知 → 承認 (チェックリスト 5 項目、承認者・所要時間・リスクの記録) | `watch.py` | なし |
| AI 提案と人の承認の一致率 (`match_rate`) | `/api/proposals/metrics` | なし |
| FeedbackEvent と、ルールへの昇格 | `feedback.py` | なし |
| 自己成長 KPI | `/api/kpi` | なし |
| 過去事例の検索 | `knowledge.py` | なし |
| 既存トピックのデータプロダクト化 (PR 下書き、Rego 雛形、CI 検査) | `onboarding.py` / `pr_draft.py` / `pipeline_run.py` | なし (SDK は登録のみ) |
| 入力の制限、プロンプトインジェクション対策 | 各ハンドラ | なし |

## 4. 取り込み優先度 (案)

統合の形: **console は組織内の運用層のまま残し、外側に ODS の窓口を足す**。

| 順 | 内容 | 規模 | 理由 |
|---|---|---|---|
| 1 | `products.json` / `data-product.yaml` を JSON-LD (ODS の `DomainApp` / `Endpoint` 形式) で出す読み取り API | 小 | 既存データの変換だけ。ODS 側の形式が読めて初めて Discovery 登録に進める |
| 2 | SDK-docker-compose を別環境で動かし、L2 / L3 の挙動を確かめる | 小 | 仕様だけでは Binding の細部がわからない。本番には触れない |
| 3 | Discovery Service への登録 | 中 (**保留**) | 下の「6. 登録の調査結果」のとおり、現状の実装には合わない。先に判断が要る |
| 4 | 外部公開 API を L2 ゲートウェイ越しにする。IdP は Keycloak、認可は OpenFGA | 大 | Kafka は直接出せない。Trino か REST のデータプロダクト API が候補 |
| 5 | イベント連携 (RabbitMQ / MQTT ↔ Kafka) | 中 | Crawler の差分通知を使う場合のみ。Kafka Connect のコネクタで足りる見込み |
| 後 | 契約 (P1) / 課金 (Payment) | — | P1 は仕様が未公開。課金は要件が出てから |

## 5. 未確認と注意

- ODP 各プロトコルの Binding (HTTP の具体仕様) と、ODS-RAM V2 の章 03・05 は読んでいない。
- GitHub は 20 リポジトリのうち 10 件しか一覧で確認できていない。CF- のリポジトリは見つからなかった。
- 「Kafka と統合できる」という記述は推測である。読んだリポジトリに Kafka への言及は無い。
- 認証制度は無い。IPA は「準拠」「適合」「認証」の表現を避けるよう求めている。ロゴも許諾なしでは使えない。
- ODP は CC BY 4.0 (出典表示が必要)。参照実装は MIT だが、著作権者がリポジトリごとに異なる (NTT データ系、IntentExchange 系ほか)。再配布時は各 LICENSE を確認する。

## 6. 登録 (Discovery Service) の調査結果 (2026-12-22)

L4-discovery-service と SDK-for-semantics の実装を読んだ結果。

- 通信は JSON-RPC 2.0 の POST。`registerDomainApplication` は `domainAppId` / `domainAppName` / `domainAppDescription` / `domainAppRdf` (JSON-LD を**文字列**で) が必須。応答は空の `result`。
- **TTL・キープアライブは実装に無い** (ODP の仕様書には書かれている)。寿命は明示の `unregister*` だけ。認証も無い。SHACL 検証も無い。
- `domainAppId` には **SPARQL エンドポイントの URL** を使う。SDK は SPARQL の URL が取れないと登録を止める。console には SPARQL エンドポイントが無い。
- サービスの種類は `uasl` / `drone` / `port` の 3 つに固定。`registerResource` も、位置情報 (緯度経度) か機体モデルが前提で、データプロダクトの形ではない。
- インスタンスは `dcterms:conformsTo` で Aspect Model (SAMM) と API 定義を指す。console 用の Aspect Model は未作成。
- Finder の登録 (`POST /v1/api/discovery-services`) は、OpenAPI が `url` を必須とするのに SDK は `serviceRdf` を送る。どちらが現行か確認できない。
- 未読: drone / port のコントローラ、`UASL_AspectModel.ttl` の後半、Finder のサーバ実装 (リポジトリに無い)。
