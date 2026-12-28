import app


def test_site_label_by_namespace():
    assert app.site_label("https://x-quarkusdroneshop-demo-b.apps.ocp.abc12.example.com") == "B サイト"
    assert app.site_label("http://s.quarkusdroneshop-demo-c.svc:8080") == "C サイト"
    assert app.site_label("https://x-quarkusdroneshop-demo.apps.ocp.zzzzz.example.com") is None


def test_links_follow_site_namespace(monkeypatch):
    base = "https://dataproducts-%s-quarkusdroneshop-demo-%s.apps.ocp.abc12.example.com"
    monkeypatch.setenv("FLINK_URL", ",".join(base % ("flink", s) for s in "abc"))
    for env in ("LAKEKEEPER_URL", "APICURIO_URL", "MINIO_URL", "KAFKA_UI_SITES"):
        monkeypatch.delenv(env, raising=False)
    links = app.site_links({"trino": base % ("trino", "a")})
    assert links["C"]["trino"] == base % ("trino", "c")
    assert links["B"]["kafka"] == "https://shop-console-quarkusdroneshop-demo-b.apps.ocp.abc12.example.com"
