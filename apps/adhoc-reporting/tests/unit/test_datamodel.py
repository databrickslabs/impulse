import json
from types import SimpleNamespace

import pytest
from databricks.sdk.errors import NotFound
from pydantic import ValidationError

from server import datamodel
from server.datamodel import DataModel, Source, best_description, channels_query, description_text, parse, reference, resolve, uuts_query
from server.spec import Window
from server.user import User
from tests.fixtures import demo

TABLES = {
    "container_metrics": "c.s.container_metrics",
    "channel_metrics": "c.s.channel_metrics",
    "channels": "c.s.channels",
    "container_tags": "c.s.container_tags",
    "channel_tags": "c.s.channel_tags",
}


def source(uut_source: str) -> Source:
    return Source(
        catalog="c",
        schema="s",
        tables=TABLES,
        columns={},
        data_type="RAW",
        uut_source=uut_source,
        uut_key="vehicle_key",
        issues=[],
    )


def user_without(tables: set[str], columns: set[str] = frozenset()) -> User:
    def get(full_name: str) -> SimpleNamespace:
        table = full_name.split(".")[-1]
        if table in tables:
            raise NotFound(f"Table {full_name} does not exist")
        return SimpleNamespace(columns=[SimpleNamespace(name=c) for c in demo.COLUMNS[table] if c not in columns])

    return User("user@example.com", SimpleNamespace(tables=SimpleNamespace(get=get)))


def test_physical_uses_inverse_mapping():
    model = DataModel(solver_config={"container_metrics": {"column_name_mapping": {"rec_id": "container_id"}}})
    assert model.physical("container_metrics", "container_id") == "rec_id"
    assert model.physical("container_metrics", "start_dt") == "start_dt"


def test_resolve_without_tag_tables():
    found = resolve(user_without({"container_tags", "channel_tags"}), DataModel(), "c", "wide")
    assert found.issues == []
    assert (found.uut_source, found.uut_key) == ("column", "vehicle_key")
    assert found.tables["container_tags"] is None and found.tables["channel_tags"] is None


def test_missing_uut_id_names_the_setting():
    found = resolve(user_without({"container_tags"}, {"vehicle_key"}), DataModel(), "c", "no_uut")
    assert found.uut_source is None
    assert found.issues == [
        "No unit under test id: container_metrics has no vehicle_key column and there is no container_tags table. "
        "Set uut.key on the Data model page."
    ]


def test_uuts_by_column():
    statement, params = uuts_query(DataModel(), source("column"))
    assert "CAST(cm.`vehicle_key` AS STRING) AS id" in statement
    assert "FROM `c`.`s`.`container_metrics` cm" in statement
    assert params == {}


def test_uuts_by_tag_applies_mapping_and_filters():
    model = DataModel(
        solver_config={"container_tags": {"column_name_mapping": {"entity_id": "container_id"}, "filters": {"parent_id": "p1"}}}
    )
    statement, params = uuts_query(model, source("tag"))
    assert "t.`entity_id`" in statement
    assert "t.`value` IS NOT NULL" in statement
    assert "t.`parent_id` = :container_tags_f0" in statement
    assert params == {"uut_key": "vehicle_key", "container_tags_f0": "p1"}


def test_unknown_config_key_rejected():
    with pytest.raises(ValidationError):
        DataModel.model_validate({"tablez": {}})
    with pytest.raises(ValidationError):
        DataModel.model_validate({"tables": {"poi_channels": "poi_channels"}})


def test_reference_documents_every_setting():
    rows = {r["key"]: r for r in reference()}
    assert all(r["description"] for r in rows.values())
    assert {"tables.channels", "tables.channel_tags", "uut.source", "uut.key", "time_columns.start", "time_columns.stop"} <= rows.keys()
    assert not {"tables", "uut", "time_columns"} & rows.keys()
    assert rows["channel_identity"]["default"] == "[channel_name]"
    assert rows["data_type"]["default"] == "empty"
    assert rows["time_unit"]["default"] == "us"
    assert rows["solver_config"]["example"].startswith("solver_config:")
    assert rows["tables.channels"]["example"] is None
    for r in rows.values():
        if r["example"]:
            parse(r["example"])


def wide_source(metric_columns: list[str]) -> Source:
    return source("column").model_copy(
        update={"tables": {**TABLES, "container_tags": None, "channel_tags": None}, "columns": {"channel_metrics": metric_columns}}
    )


def test_plain_descriptions_stay_as_they_are():
    assert description_text("  Engine   speed ") == "Engine speed"
    assert description_text("Rpm < Rpm of MIN") == "Rpm < Rpm of MIN"
    assert description_text("<0.5 V: sensor open; >4.5 V: short") == "<0.5 V: sensor open; >4.5 V: short"
    assert description_text("Torque &amp; speed") == "Torque &amp; speed"
    assert description_text(None) == description_text("") == ""
    long = description_text("x" * 1000)
    assert len(long) == 300 and long.endswith("…")


def test_xml_descriptions_give_their_text():
    """MDF4 comments are the exception; they give their TX text."""
    mdf = (
        '<CNcomment xmlns="http://www.asam.net/mdf/v4"><TX> Rail pressure\n setpoint &amp; limit</TX>'
        "<names><display>Fu_pRailSet</display></names><raster>0.1</raster></CNcomment>"
    )
    assert description_text(mdf) == "Rail pressure setpoint & limit"
    assert description_text('<CNcomment><TX xml:lang="en">Engine speed</TX></CNcomment>') == "Engine speed"
    assert description_text('<CNcomment><TX xmlns="http://www.asam.net/mdf/v4">Engine speed</TX></CNcomment>') == "Engine speed"
    assert description_text("<mdf:CNcomment><mdf:TX>Engine speed</mdf:TX></mdf:CNcomment>") == "Engine speed"
    assert description_text("<CNcomment><TX>Engine speed that was cut") == "Engine speed that was cut"
    assert description_text("<CNcomment><TX><![CDATA[Rpm < 900]]></TX></CNcomment>") == "Rpm < 900"
    for empty in ["<CNcomment><TX/><names><display>DTR</display></names></CNcomment>", "<TX />", "<CNcomment/>"]:
        assert description_text(empty) == ""
    for without_tx in ["<CNcomment><names><display>DTR</display></names></CNcomment>", "<cncomment><raster>0.1</raster></cncomment>"]:
        assert description_text(without_tx) == ""
    assert description_text('<?xml version="1.0"?><comment><b>Engine</b> speed</comment>') == "Engine speed"
    assert description_text("<TXT>Engine speed</TXT>") == "Engine speed"


def test_best_description_prefers_readable_text():
    candidates = ["<CNcomment><TX/><names><display>nmot_with_a_long_display_name</display></names></CNcomment>", "Engine speed"]
    assert best_description(json.dumps(candidates)) == "Engine speed"
    assert best_description(json.dumps(["Speed", "Engine speed"])) == best_description(json.dumps(["Engine speed", "Speed"])) == "Engine speed"
    assert best_description(None) == best_description("[]") == ""


def test_channels_return_the_best_description(monkeypatch):
    row = {"i0": "nmot", "unit": "rpm", "descriptions": json.dumps(["<CNcomment><TX/></CNcomment>", "Engine speed"]), "containers": "3"}
    monkeypatch.setattr(datamodel.sql, "query", lambda user, statement, params: [row])
    found = datamodel.channels(None, DataModel(), source("column"), [], Window())
    assert found == [{"channel": {"channel_name": "nmot"}, "unit": "rpm", "description": "Engine speed", "containers": 3, "min": None, "max": None}]


def test_channels_query_reads_description_column():
    statement, _ = channels_query(DataModel(), wide_source(["container_id", "channel_id", "channel_name", "unit", "description"]), [], Window())
    assert "CAST(m.`description` AS STRING) AS d" in statement
    assert "TO_JSON(SLICE(COLLECT_SET(x.d), 1, 5)) AS descriptions" in statement


def test_channels_query_without_descriptions():
    columns = ["container_id", "channel_id", "channel_name", "unit", "description"]
    assert "description" not in channels_query(DataModel(description_key=None), wide_source(columns), [], Window())[0]
    assert "description" not in channels_query(DataModel(), wide_source(columns[:-1]), [], Window())[0]


def test_channels_query_pivots_description_tag():
    statement, params = channels_query(DataModel(), source("column"), [], Window())
    assert params["k0"] == "channel_name" and params["k1"] == "unit" and params["k2"] == "description"
    assert "MAX(CASE WHEN t.`key` = :k2 THEN t.`value` END) AS d" in statement
    assert "TO_JSON(SLICE(COLLECT_SET(x.d), 1, 5)) AS descriptions" in statement
