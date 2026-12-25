"""Make standardization/place_shapes.npz from the public-domain Natural Earth maps.

    python tools/build_place_shapes.py ne_10m_admin_0_map_units.geojson ne_10m_geography_marine_polys.geojson

Needs shapely, which the website itself does not. Run it again only when borders or country names change.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import numpy as np
from shapely.geometry import shape

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from lib.fetchm_runtime.metadata import COUNTRY_MAPPING  # noqa: E402

OUTPUT = ROOT / "standardization" / "place_shapes.npz"
# Natural Earth name -> name used on the site. Everything else must match by itself.
SAME_PLACE = {
    "United States of America": "United States", "The Bahamas": "Bahamas", "Curaçao": "Curacao", "Czechia": "Czech Republic",
    "Macao S.A.R": "Macau", "Hong Kong S.A.R.": "Hong Kong", "East Timor": "Timor-Leste", "eSwatini": "Eswatini",
    "United Republic of Tanzania": "Tanzania", "Republic of Serbia": "Serbia", "Federated States of Micronesia": "Micronesia",
    "United States Virgin Islands": "Virgin Islands", "São Tomé and Principe": "Sao Tome and Principe", "Vatican": "Vatican City",
    "Aland": "Finland", "Baykonur Cosmodrome": "Kazakhstan", "South Georgia and the Islands": "South Georgia and the South Sandwich Islands",
}
# Places whose country is disputed, so a coordinate there names none.
DISPUTED = {
    "Paracel Islands", "Spratly Islands", "Siachen Glacier", "Bir Tawil", "Cyprus No Mans Area", "Northern Cyprus", "Scarborough Reef",
    "Southern Patagonian Ice Field", "Brazilian Island", "UNDOF", "Korean Demilitarized Zone (north)", "Korean Demilitarized Zone (south)",
}
MEDITERRANEAN = {
    "Mediterranean Sea", "Adriatic Sea", "Aegean Sea", "Alboran Sea", "Balearic Sea", "Golfe du Lion", "Gulf of Gabès", "Gulf of Sidra",
    "Ionian Sea", "Ligurian Sea", "Sea of Crete", "Tyrrhenian Sea",
}
BALTIC = {"Baltic Sea", "Gulf of Bothnia", "Gulf of Finland", "Gulf of Riga", "Mecklenburger Bucht", "Stettiner Haff", "Kaliningrad"}
ARCTIC = {
    "Arctic Ocean", "Barents Sea", "Beaufort Sea", "Chukchi Sea", "East Siberian Sea", "Kara Sea", "Laptev Sea", "Lincoln Sea", "White Sea",
    "Greenland Sea", "Baffin Bay", "Amundsen Gulf", "Gulf of Ob", "Yenisey Gulf", "Khatanga Gulf", "The North Western Passages",
}
SOUTHERN = {"SOUTHERN OCEAN", "Amundsen Sea", "Bellingshausen Sea", "Davis Sea", "McMurdo Sound", "Marguerite Bay", "Prydz Bay", "Ross Sea", "Weddell Sea", "Bransfield Strait"}
ATLANTIC = {
    "North Atlantic Ocean", "South Atlantic Ocean", "Bay of Biscay", "Bay of Fundy", "Bight of Benin", "Bight of Biafra", "Bahía de Campeche",
    "Bristol Channel", "Caribbean Sea", "Chesapeake Bay", "Davis Strait", "Delaware Bay", "Denmark Strait", "English Channel", "Gulf of Guinea",
    "Gulf of Honduras", "Gulf of Maine", "Gulf of Mexico", "Gulf of Saint Lawrence", "Irish Sea", "Inner Seas", "Labrador Sea", "Long Island Sound",
    "Massachusetts Bay", "Norwegian Sea", "Río de la Plata", "Sargasso Sea", "Scotia Sea", "Straits of Florida", "Yucatan Channel",
}
INDIAN = {
    "INDIAN OCEAN", "Andaman Sea", "Arabian Sea", "Bab el Mandeb", "Bay of Bengal", "Gulf of Aden", "Gulf of Aqaba", "Gulf of Kutch", "Gulf of Khambhät",
    "Gulf of Mannar", "Gulf of Martaban", "Gulf of Oman", "Gulf of Suez", "Laccadive Sea", "Mozambique Channel", "Palk Strait", "Persian Gulf", "Red Sea",
    "Strait of Malacca", "Timor Sea", "Great Australian Bight",
}
PACIFIC = {
    "North Pacific Ocean", "South Pacific Ocean", "Banda Sea", "Bering Sea", "Bismarck Sea", "Bo Hai", "Celebes Sea", "Cook Inlet", "Coral Sea",
    "East China Sea", "Golfo de California", "Golfo de Panamá", "Great Barrier Reef", "Gulf of Alaska", "Gulf of Thailand", "Gulf of Tonkin", "Hangzhou Bay",
    "Java Sea", "Korea Strait", "Luzon Strait", "Makassar Strait", "Molucca Sea", "Monterey Bay", "Philippine Sea", "Prince William Sound",
    "Salish Sea", "San Francisco Bay", "Sea of Japan", "Sea of Okhotsk", "Solomon Sea", "South China Sea", "Sulu Sea", "Taiwan Strait", "Yellow Sea",
}
SEAS = {"North Sea": {"North Sea"}, "Tasman Sea": {"Tasman Sea"}, "Mediterranean Sea": MEDITERRANEAN, "Baltic Sea": BALTIC, "Arctic Ocean": ARCTIC,
        "Southern Ocean": SOUTHERN, "Atlantic Ocean": ATLANTIC, "Indian Ocean": INDIAN, "Pacific Ocean": PACIFIC}


def country_of(properties: dict) -> str:
    if properties["GEOUNIT"] in DISPUTED:
        return ""
    for name in (properties["GEOUNIT"], properties["NAME_LONG"], properties["ADMIN"]):
        name = SAME_PLACE.get(name, name)
        if name in COUNTRY_MAPPING:
            return name
    return ""


def main(land_file: str, sea_file: str) -> None:
    names, points, starts, owners, sea = [], [], [0], [], []

    def add(name: str, geometry, is_sea: bool, detail: float) -> None:
        geometry = geometry.simplify(detail)
        for polygon in getattr(geometry, "geoms", [geometry]):
            names.append(name)
            sea.append(is_sea)
            for ring in (polygon.exterior, *polygon.interiors):
                points.append(np.asarray(ring.coords)[:, :2])
                starts.append(starts[-1] + len(ring.coords))
                owners.append(len(names) - 1)

    unknown = []
    for feature in json.loads(Path(land_file).read_text())["features"]:
        name = country_of(feature["properties"])
        if not name:
            unknown.append(feature["properties"]["GEOUNIT"])
        add(name, shape(feature["geometry"]), False, 0.001)
    ocean = {part: name for name, parts in SEAS.items() for part in parts}
    for feature in json.loads(Path(sea_file).read_text())["features"]:
        name = ocean.get(feature["properties"].get("name") or "")
        if name:
            add(name, shape(feature["geometry"]), True, 0.01)
    np.savez_compressed(OUTPUT, points=np.concatenate(points).astype("float32"), starts=np.array(starts, dtype="int32"),
                        owners=np.array(owners, dtype="int32"), names=np.array(names), sea=np.array(sea))
    print(len(names), "areas,", starts[-1], "points,", OUTPUT.stat().st_size, "bytes; no country for", sorted(unknown))
    print("never matched:", sorted(set(ocean) - {f["properties"].get("name") for f in json.loads(Path(sea_file).read_text())["features"]}))


if __name__ == "__main__":
    main(*sys.argv[1:3])
