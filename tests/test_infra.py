"""Keep the CloudFormation catalog, the Parquet schemas, the SQL and the repository hygiene in step."""
import re

import duckdb
import pyarrow as pa
import pytest
import yaml

from chronosledger import schemas
from common import ROOT, sql

HIVE = {
    pa.string(): "string", pa.int64(): "bigint", pa.float64(): "double", pa.bool_(): "boolean", schemas.TS: "timestamp",
}
EXPECTED = {
    **{t: schemas.silver_schema(t) for t in schemas.TABLES},
    "fact_order_reconciliation": schemas.FACT_SCHEMA,
    "agg_state_monthly_kpis": schemas.AGG_SCHEMA,
    "quarantine": schemas.QUARANTINE_SCHEMA,
}


class CfnLoader(yaml.SafeLoader):
    pass


CfnLoader.add_multi_constructor(
    "!", lambda loader, _, node: loader.construct_scalar(node)
    if isinstance(node, yaml.ScalarNode) else loader.construct_sequence(node)
)


def load_template() -> dict:
    return yaml.load((ROOT / "infra/template.yaml").read_text(encoding="utf-8"), CfnLoader)["Resources"]


@pytest.fixture(scope="module")
def resources():
    return load_template()


def test_glue_tables_match_parquet_schemas(resources):
    tables = {
        r["Properties"]["TableInput"]["Name"]: r["Properties"]["TableInput"]
        for r in resources.values() if r["Type"] == "AWS::Glue::Table"
    }
    assert tables.keys() == EXPECTED.keys()
    for name, schema in EXPECTED.items():
        columns = {c["Name"]: c["Type"] for c in tables[name]["StorageDescriptor"]["Columns"]}
        assert columns == {f.name: HIVE[f.type] for f in schema}, name
        if name != "quarantine":
            years = tables[name]["Parameters"]["projection.purchase_year.values"].split(",")
            assert years == ["0", *map(str, range(schemas.MIN_YEAR, schemas.MAX_YEAR + 1))]


def test_named_queries_match_sql_files(resources):
    for r in resources.values():
        if r["Type"] == "AWS::Athena::NamedQuery":
            assert r["Properties"]["QueryString"].strip() == sql(r["Properties"]["Name"][:2]).strip()


def test_iam_has_no_wildcards(resources):
    policies = [p["PolicyDocument"] for p in resources["ProcessorRole"]["Properties"]["Policies"]]
    managed = [r for r in resources.values() if r["Type"] == "AWS::IAM::ManagedPolicy"]
    policies += [r["Properties"]["PolicyDocument"] for r in managed]
    for statement in (s for p in policies for s in p["Statement"]):
        actions = statement["Action"] if isinstance(statement["Action"], list) else [statement["Action"]]
        targets = statement["Resource"] if isinstance(statement["Resource"], list) else [statement["Resource"]]
        assert not [a for a in actions if "*" in a]
        assert "*" not in targets


def test_timeouts_are_ordered(resources):
    from chronosledger.handler import LEASE_SECONDS

    function = resources["ProcessorFunction"]["Properties"]["Timeout"]
    visibility = resources["IngestQueue"]["Properties"]["VisibilityTimeout"]
    assert function < LEASE_SECONDS < visibility


@pytest.mark.parametrize("path", sorted((ROOT / "sql").glob("*.sql")), ids=lambda p: p.stem)
def test_sql_files_run(path):
    con = duckdb.connect()
    for name, schema in EXPECTED.items():
        keys = ("table_name", "batch_id") if name == "quarantine" else ("purchase_year", "purchase_month")
        empty = schema.empty_table()  # noqa: F841 - DuckDB reads it by name
        kind = "VARCHAR" if name == "quarantine" else "INTEGER"
        con.execute(f"CREATE TABLE {name} AS SELECT *, {', '.join(f'NULL::{kind} AS {k}' for k in keys)} FROM empty")
    con.execute(path.read_text())


def test_no_credentials_in_the_repository():
    pattern = re.compile(r"(AKIA|ASIA)[0-9A-Z]{16}|aws_secret_access_key\s*=|-----BEGIN [A-Z ]*PRIVATE KEY")
    for folder in ("src", "scripts", "infra", "sql", ".github"):
        for path in (ROOT / folder).rglob("*"):
            if path.is_file() and path.suffix != ".pyc":
                assert not pattern.search(path.read_text(encoding="utf-8")), path
