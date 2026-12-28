import os, sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import app


def test_empty_without_source_and_filled_with_one(tmp_path, monkeypatch):
    monkeypatch.setattr(app, "SETTINGS_FILE", str(tmp_path / "settings.json"))
    for k in ("OPENMETADATA_URL", "SAMPLE_CATALOG"):
        monkeypatch.delenv(k, raising=False)
    empty = app.view_catalog()
    assert empty["no_source"] and empty["products"] == [] and empty["apps"] == []
    assert empty["domains"]
    app.save_settings({"om_url": "", "om_token": "", "links": {"developerhub": "https://hub.example.com"}})
    assert app.view_catalog()["products"]
    app.save_settings({"om_url": "https://om.example.com", "om_token": "", "links": {}})
    assert app.view_catalog()["products"]
