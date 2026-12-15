import json

from server.descriptions import best, text


def test_plain_descriptions_stay_as_they_are():
    assert text("  Engine   speed ") == "Engine speed"
    assert text("Rpm < Rpm of MIN") == "Rpm < Rpm of MIN"
    assert text("<0.5 V: sensor open; >4.5 V: short") == "<0.5 V: sensor open; >4.5 V: short"
    assert text("Torque &amp; speed") == "Torque &amp; speed"
    assert text(None) == text("") == ""
    long = text("x" * 1000)
    assert len(long) == 300 and long.endswith("…")


def test_xml_descriptions_give_their_text():
    """MDF4 comments are the exception; they give their TX text."""
    mdf = (
        '<CNcomment xmlns="http://www.asam.net/mdf/v4"><TX> Rail pressure\n setpoint &amp; limit</TX>'
        "<names><display>Fu_pRailSet</display></names><raster>0.1</raster></CNcomment>"
    )
    assert text(mdf) == "Rail pressure setpoint & limit"
    assert text('<CNcomment><TX xml:lang="en">Engine speed</TX></CNcomment>') == "Engine speed"
    assert text('<CNcomment><TX xmlns="http://www.asam.net/mdf/v4">Engine speed</TX></CNcomment>') == "Engine speed"
    assert text("<mdf:CNcomment><mdf:TX>Engine speed</mdf:TX></mdf:CNcomment>") == "Engine speed"
    assert text("<CNcomment><TX>Engine speed that was cut") == "Engine speed that was cut"
    assert text("<CNcomment><TX><![CDATA[Rpm < 900]]></TX></CNcomment>") == "Rpm < 900"
    for empty in ["<CNcomment><TX/><names><display>DTR</display></names></CNcomment>", "<TX />", "<CNcomment/>"]:
        assert text(empty) == ""
    for without_tx in ["<CNcomment><names><display>DTR</display></names></CNcomment>", "<cncomment><raster>0.1</raster></cncomment>"]:
        assert text(without_tx) == ""
    assert text('<?xml version="1.0"?><comment><b>Engine</b> speed</comment>') == "Engine speed"
    assert text("<TXT>Engine speed</TXT>") == "Engine speed"


def test_best_prefers_readable_text():
    candidates = ["<CNcomment><TX/><names><display>nmot_with_a_long_display_name</display></names></CNcomment>", "Engine speed"]
    assert best(json.dumps(candidates)) == "Engine speed"
    assert best(json.dumps(["Speed", "Engine speed"])) == best(json.dumps(["Engine speed", "Speed"])) == "Engine speed"
    assert best(None) == best("[]") == ""
