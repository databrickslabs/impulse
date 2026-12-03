import yaml

from server.settings import ROOT


def load(name: str) -> dict:
    return yaml.safe_load((ROOT / name).read_text())


def test_marketplace_manifest_matches_the_bundle():
    manifest = load("manifest.yaml")
    app = load("databricks.yml")["resources"]["apps"]["impulse_app"]
    assert manifest["user_api_scopes"] == app["user_api_scopes"]
    assert [(r["name"], r["sql_warehouse_spec"]["permission"]) for r in manifest["resource_specs"]] == [
        (r["name"], r["sql_warehouse"]["permission"]) for r in app["resources"]
    ]
