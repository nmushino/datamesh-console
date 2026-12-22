import json, os, sys

sys.path.insert(0, os.path.dirname(os.path.dirname(__file__)))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(__file__)), "tools"))
import glossary as G
import sql_lineage as L
from test_glossary import PRODUCTS, terms

HERE = os.path.dirname(os.path.dirname(__file__))
LINEAGE = json.load(open(os.path.join(HERE, "lineage.json")))

SQL = """
CREATE TABLE src (a STRING) WITH ('connector'='kafka','topic'='${ORDER_EVENTS_TOPIC}');
CREATE TABLE sink_t (a STRING) WITH ('connector'='kafka','topic'='dataproduct-x');
CREATE TABLE ice (a STRING) WITH ('connector'='iceberg');
CREATE TEMPORARY VIEW v AS SELECT a FROM (SELECT a FROM src) t;
-- INSERT INTO ignored FROM nowhere;
EXECUTE STATEMENT SET
BEGIN
INSERT INTO sink_t SELECT a FROM v;
INSERT INTO ice SELECT a FROM v;
END;
"""


def test_parse_resolves_views_env_and_skips_iceberg():
    assert L.parse(SQL) == [("dataproduct-x", ["dataproduct-order-events"])]


def test_unresolved_names_are_kept_marked():
    r = L.parse("CREATE TABLE s (a INT) WITH ('connector'='kafka','topic'='t');\nINSERT INTO s SELECT a FROM nowhere;")
    assert r == [("t", ["?nowhere"])]


def test_site_prefix_removed():
    assert L.norm("shop-asite.orders-in") == "orders-in" and L.norm("${EIGHTY_SIX_TOPIC}") == "eighty-six"


def test_committed_lineage_is_consistent_with_sql_repo_when_present():
    root = os.path.join(HERE, "..", "datamesh-dataproducts")
    if not os.path.isdir(root): return     # このリポジトリ単独では、SQL が無い
    assert L.build(root) == LINEAGE, "lineage.json が古いです: python3 tools/sql_lineage.py ../datamesh-dataproducts > lineage.json"


def test_candidates_from_sql_drop_the_overcounted_pairs():
    r = G.candidates(PRODUCTS, terms(), LINEAGE)
    pairs = {(c["from_term"], c["to_term"]) for c in r["candidates"]}
    assert ("G.StockoutRisk", "G.OrderEvents") in pairs and ("G.SalesTrends5m", "G.OrderEvents") in pairs
    assert ("G.AssemblyOrderWork", "G.ComponentStockQuantity") in pairs
    assert ("G.StockoutRisk", "G.InventoryEvents") not in pairs          # SQL では、stockout_risk は order-events だけを読む
    assert ("G.AssemblyDispatch", "G.ComponentStockQuantity") not in pairs   # SQL では、assembly_dispatch は orders-in だけを読む
    assert r["source"] == "flink-sql" and len(r["candidates"]) == 7


def test_without_lineage_falls_back_to_product_cross_product():
    r = G.candidates(PRODUCTS, terms())
    assert r["source"] == "products.json" and len(r["candidates"]) == 9
