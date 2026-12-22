"""Quarkus アプリのソースから「事実」を機械的に抜き出す (LLM は使わない)。

入力: GitHub の URL (https://github.com/<owner>/<repo>[/tree/<ref>])。tarball を HTTPS で取得して解析する。
出力: facts (依存 / 設定 / Kafka チャネル / REST / DB / REST クライアント) と、そこから作る「アプリ定義」の下書き。
LLM は説明文・ドメイン・リネージ候補だけを後から足す (ここでは根拠のある項目だけを返す)。
"""
import io, os, re, tarfile, urllib.request, xml.etree.ElementTree as ET

MAX_BYTES = 30 * 1024 * 1024
MAX_FILE = 512 * 1024
_URL = re.compile(r"^https://github\.com/([\w.-]+)/([\w.-]+?)(?:\.git)?(?:/tree/([\w./-]+))?/?$")


def parse_url(u):
    m = _URL.match((u or "").strip())
    if not m:
        raise ValueError("GitHub の URL (https://github.com/<owner>/<repo>) を指定してください")
    return m.group(1), m.group(2), m.group(3) or "HEAD"


def fetch(url, token=""):
    """tarball を取得して {相対パス: 文字列} にする (対象の拡張子だけ・サイズ上限あり)。"""
    o, r, ref = parse_url(url)
    req = urllib.request.Request("https://codeload.github.com/%s/%s/tar.gz/%s" % (o, r, ref))
    if token:
        req.add_header("Authorization", "Bearer " + token)
    with urllib.request.urlopen(req, timeout=60) as f:
        data = f.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError("リポジトリが大きすぎます (30MB 超)")
    files = {}
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as t:
        for m in t:
            if not m.isfile() or m.size > MAX_FILE:
                continue
            p = m.name.split("/", 1)[-1]
            if "/node_modules/" in "/" + p or "/target/" in "/" + p:
                continue
            if p.endswith((".java", ".xml", ".properties", ".yaml", ".yml", ".gradle", ".kts", ".json")):
                files[p] = t.extractfile(m).read().decode("utf-8", "replace")
    return files


def read_dir(path):
    files = {}
    for root, ds, fs in os.walk(path):
        ds[:] = [d for d in ds if d not in (".git", "node_modules", "target", "build")]
        for n in fs:
            if n.endswith((".java", ".xml", ".properties", ".yaml", ".yml", ".gradle", ".kts", ".json")):
                p = os.path.join(root, n)
                if os.path.getsize(p) <= MAX_FILE:
                    files[os.path.relpath(p, path)] = open(p, encoding="utf-8", errors="replace").read()
    return files


def _flat_yaml(txt):
    """インデント YAML を a.b.c=値 に平らにする (簡易。リストや複雑な記法は対象外)。"""
    out, stack = {}, []
    for ln in txt.splitlines():
        if not ln.strip() or ln.lstrip().startswith("#"):
            continue
        ind = len(ln) - len(ln.lstrip())
        m = re.match(r"\s*([\w.\-\"'\[\]%]+):\s*(.*)$", ln)
        if not m:
            continue
        while stack and stack[-1][0] >= ind:
            stack.pop()
        k, v = m.group(1).strip("\"'"), m.group(2).split(" #")[0].strip().strip("\"'")
        path = ".".join([s[1] for s in stack] + [k])
        if v:
            out[path] = v
        else:
            stack.append((ind, k))
    return out


def _props(files):
    p = {}
    for name, txt in sorted(files.items()):
        base = os.path.basename(name)
        if not re.match(r"application(-\w+)?\.(properties|ya?ml)$", base) or "src/test" in name:
            continue
        if base.endswith(".properties"):
            for ln in txt.splitlines():
                m = re.match(r"\s*([^#=\s][^=]*?)\s*=\s*(.*)$", ln)
                if m:
                    p.setdefault(m.group(1), m.group(2).strip())
        else:
            for k, v in _flat_yaml(txt).items():
                p.setdefault(k, v)
    for k, v in list(p.items()):          # 本番の設定 (%prod.) を、同じキーの設定より優先する
        if k.startswith("%prod."):
            p[k[len("%prod."):]] = v
    return {k: v for k, v in p.items() if not k.startswith("%")}


def resolve(v):
    """${名前:既定値} は既定値にする。既定値のない ${名前} は None (環境変数の実際の値を見ないと分からない)。"""
    if v is None:
        return None
    m = re.fullmatch(r"\$\{[^}:]+:([^}]*)\}", v.strip())
    if m:
        return m.group(1)
    return None if "${" in v else v


def bootstrap_site(props, direction, channel):
    """チャネルが使う Kafka のサイト (A/B/C)。bootstrap.servers の環境変数名 (ASITE_ / BSITE_ / CSITE_) で決める。分からなければ ""。"""
    for k in ("mp.messaging.%s.%s.bootstrap.servers" % (direction, channel), "kafka.bootstrap.servers"):
        m = re.search(r"\$\{([ABC])SITE_", props.get(k, ""))
        if m:
            return m.group(1)
    return ""


def _deps(files):
    deps, art = [], {}
    for name, txt in files.items():
        if os.path.basename(name) == "pom.xml" and name.count("/") <= 1:
            try:
                root = ET.fromstring(re.sub(r'\sxmlns="[^"]+"', "", txt, count=1))
            except Exception:
                continue
            art = art or dict(groupId=(root.findtext("groupId") or ""), artifactId=(root.findtext("artifactId") or ""), version=(root.findtext("version") or ""))
            for d in root.iter("dependency"):
                if (d.findtext("scope") or "") == "test":
                    continue
                deps.append("%s:%s" % (d.findtext("groupId") or "", d.findtext("artifactId") or ""))
        elif os.path.basename(name) in ("build.gradle", "build.gradle.kts") and name.count("/") <= 1:
            deps += re.findall(r"""(?:implementation|api)\s*\(?\s*["']([\w.\-]+:[\w.\-]+)""", txt)
    return sorted(set(deps)), art


def analyze(files):
    props = _props(files)
    deps, art = _deps(files)
    java = {n: t for n, t in files.items() if n.endswith(".java") and "src/test" not in n}
    incoming, outgoing, tables, paths, clients = set(), set(), set(), set(), set()
    for n, t in java.items():
        incoming |= set(re.findall(r'@Incoming\(\s*"([^"]+)"', t))
        outgoing |= set(re.findall(r'@Outgoing\(\s*"([^"]+)"', t))
        for ch in re.findall(r'@Channel\(\s*"([^"]+)"', t):    # @Channel は、読む側 (Multi の注入) のこともある。設定が incoming だけなら書く側にしない
            if any(k.startswith("mp.messaging.incoming.%s." % ch) for k in props) and not any(k.startswith("mp.messaging.outgoing.%s." % ch) for k in props):
                continue
            outgoing.add(ch)
        tables |= set(re.findall(r'@Table\(\s*name\s*=\s*"([^"]+)"', t))
        if "@Entity" in t and not re.search(r"@Table", t):
            m = re.search(r"class\s+(\w+)", t)
            if m:
                tables.add(m.group(1).lower())
        base = re.search(r'@Path\(\s*"([^"]*)"', t.split("class ", 1)[0]) if "@Path" in t else None
        if base:
            for sub in re.findall(r'@(GET|POST|PUT|DELETE|PATCH)\b(?:(?!@(?:GET|POST|PUT|DELETE|PATCH)\b).){0,200}?(?:@Path\(\s*"([^"]*)")?', t, re.S):
                paths.add("%s %s" % (sub[0], (base.group(1).rstrip("/") + "/" + sub[1].lstrip("/")).rstrip("/") or "/"))
        if "@RegisterRestClient" in t:
            m = re.search(r'@RegisterRestClient\([^)]*configKey\s*=\s*"([^"]+)"', t)
            clients.add(m.group(1) if m else (re.search(r"interface\s+(\w+)", t) or [None, "rest-client"])[1])
    # Kafka: チャネル → トピック (mp.messaging.<incoming|outgoing>.<channel>.topic、無ければチャネル名)
    topics = {"consumes": [], "produces": []}
    for d, chans, key in (("incoming", incoming, "consumes"), ("outgoing", outgoing, "produces")):
        for ch in sorted(chans):
            raw = props.get("mp.messaging.%s.%s.topic" % (d, ch), ch)
            topics[key].append(dict(channel=ch, topic=resolve(raw) or raw, resolved=resolve(raw) is not None, site=bootstrap_site(props, d, ch)))
    for k, v in props.items():           # アノテーションに出てこない設定だけのチャネルも拾う
        m = re.match(r"mp\.messaging\.(incoming|outgoing)\.([^.]+)\.topic$", k)
        if m:
            key = "consumes" if m.group(1) == "incoming" else "produces"
            t = resolve(v) or v
            if t not in [x["topic"] for x in topics[key]]:
                topics[key].append(dict(channel=m.group(2), topic=t, resolved=resolve(v) is not None, site=bootstrap_site(props, m.group(1), m.group(2))))
    db = {k: v for k, v in props.items() if k.startswith("quarkus.datasource") and "password" not in k and "username" not in k}
    ext_urls = sorted({v for k, v in props.items() if (".url" in k or k.endswith("/mp-rest/url")) and v.startswith("http")})
    openapi = next((n for n in files if re.search(r"openapi\.(ya?ml|json)$", n) and "src/test" not in n), "")
    cat = [d for d in deps if d.startswith("io.quarkus:quarkus-")]
    return dict(artifact=art, dependencies=dict(quarkus=[d.split(":")[1] for d in cat], count=len(deps)),
                kafka=topics, rest=sorted(paths), rest_clients=sorted(clients), external_urls=ext_urls,
                database=dict(entities=sorted(tables), config=db), openapi_file=openapi,
                registry=props.get("mp.messaging.connector.smallrye-kafka.apicurio.registry.url", ""),
                name=props.get("quarkus.application.name", "") or art.get("artifactId", ""),
                kind="consumer" if topics["consumes"] and not topics["produces"] else "producer" if topics["produces"] and not topics["consumes"] else "service")


def draft(facts, url):
    """facts から Console のアプリ定義の下書き (consumes/produces はトピック名がそのまま見えるものだけ)。"""
    n = re.sub(r"[^a-z0-9-]+", "-", (facts["name"] or "app").lower()).strip("-")
    return dict(id=n, name=" ".join(w.capitalize() for w in n.split("-")), type="consumer" if facts["kind"] != "producer" else "producer",
                domain="", consumes=sorted({re.sub(r"^shop-\w+\.", "", x["topic"]) for x in facts["kafka"]["consumes"] if re.sub(r"^shop-\w+\.", "", x["topic"]).startswith("dataproduct-")}),
                produces=[], feeds=[], url="", source=url, purpose="")


def catalog_info(app, facts, url):
    """Developer Hub (Backstage) 用の catalog-info.yaml (承認後に人がリポジトリへ登録する下書き)。"""
    deps = ["resource:default/%s" % x["topic"] for x in facts["kafka"]["consumes"]]
    prov = ["resource:default/%s" % x["topic"] for x in facts["kafka"]["produces"]]
    y = ["apiVersion: backstage.io/v1alpha1", "kind: Component", "metadata:", "  name: %s" % app["id"],
         "  description: %s" % (app.get("description") or app["name"]), "  annotations:", "    backstage.io/source-location: url:%s" % url,
         "  tags: [quarkus%s]" % ("".join(", " + t for t in ("kafka",) if facts["kafka"]["consumes"] or facts["kafka"]["produces"])),
         "spec:", "  type: service", "  lifecycle: experimental", "  owner: %s" % (app.get("team") or "unknown")]
    if deps:
        y.append("  dependsOn: [%s]" % ", ".join(deps))
    if prov:
        y.append("  providesApis: [%s]" % ", ".join(p.split("/")[-1] for p in prov))
    return "\n".join(y) + "\n"
