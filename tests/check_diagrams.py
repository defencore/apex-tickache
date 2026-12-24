"""Check editable PNGs against the schema catalogs used by the dashboard."""

import base64
import json
import struct
import zlib
from collections import Counter
from pathlib import Path
from urllib.parse import unquote
from xml.etree import ElementTree


ROOT = Path(__file__).resolve().parents[1]


def diagram(name):
    """Read the embedded draw.io document, including compressed pages."""
    path = ROOT / "docs" / (name + ".drawio.png")
    with path.open("rb") as image:
        assert image.read(8) == b"\x89PNG\r\n\x1a\n", path
        xml = None
        while True:
            size, kind = struct.unpack(">I4s", image.read(8))
            data = image.read(size)
            assert zlib.crc32(kind + data) == int.from_bytes(image.read(4), "big"), path
            if kind in (b"tEXt", b"zTXt") and data.startswith(b"mxfile\0"):
                raw = data[7:] if kind == b"tEXt" else zlib.decompress(data[8:])
                xml = unquote(raw.decode())
            if kind == b"IEND":
                break
    assert xml, f"{path} lacks a draw.io document"
    page = ElementTree.fromstring(xml).find("diagram")
    assert page is not None, path
    model = page.find("mxGraphModel")
    if model is None:
        raw = zlib.decompress(base64.b64decode(page.text), -15)
        model = ElementTree.fromstring(unquote(raw.decode()))
    cells = {cell.get("id"): cell for cell in model.iter("mxCell")}
    assert any(c.get("vertex") == "1" and c.get("value") for c in cells.values()), path
    if name.endswith("-flow"):
        edges = [c for c in cells.values() if c.get("edge") == "1"]
        assert edges and all(c.get("source") in cells and c.get("target") in cells for c in edges), path
    return {key: c.get("value", "") for key, c in cells.items()}


def check_coverage():
    live = json.loads((ROOT / "web/schemas.json").read_text())
    history = json.loads((ROOT / "web/history-schemas.json").read_text())
    streams = diagram("exchange-coverage")
    sources = diagram("history-coverage")
    live_count = sum(map(len, live.values()))
    assert streams["scope"].split() == (
        f"{len(live)} exchanges · {live_count} market and feed combinations"
    ).split()
    assert {key.split(".")[0] for key in streams if key.endswith(".name")} == set(live)
    for venue, entries in live.items():
        for feed in entries:
            market, kind = feed.split(".")
            key = f"{venue}.{feed}"
            if kind in ("order_book_l2", "book_ticker"):
                key = f"{venue}.{kind}"
            assert streams.get(key) not in (None, "", "–"), key
        for key, label in streams.items():
            if key.startswith(venue + ".") and label in ("✓", "–"):
                assert (key.split(".", 1)[1] in entries) == (label == "✓"), key

    # Reconstruct the catalog from the actual table cells, including dashes.
    options = set()
    for key, label in sources.items():
        if key.count(".") != 2:
            continue
        venue, market, feed = key.split(".")
        assert venue in live and market in ("spot", "futures"), key
        assert label in ("File", "API", "Both", "–"), (key, label)
        if label in ("File", "Both"):
            options.add(key + ".archive")
        if label in ("API", "Both"):
            options.add(key + (".recent" if feed in ("trades", "agg_trades") else ".samples"))
    assert options == set(history), sorted(options ^ set(history))
    counts = Counter(key.rsplit(".", 1)[1] for key in options)
    assert sources["scope"].split() == (
        f"{counts['archive']} archive options · {counts['recent']} recent trade options "
        f"· {counts['samples']} sample options"
    ).split()
    print(f"Verified {live_count} live feeds and {len(options)} History options.")


if __name__ == "__main__":
    diagram("service-flow")
    diagram("history-flow")
    check_coverage()
