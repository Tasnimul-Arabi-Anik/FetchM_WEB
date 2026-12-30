"""Countries that the rest of the record shows to be another place.

All 238 country labels and every region, coordinate and text beside them were compared on 30 December 2026.
The submitted country stays the rule. It gives way only here:

* a region with an entry of its own in the INSDC country list gets that entry ("China: Hong Kong" is Hong Kong, as
  "Hong Kong" already was);
* the region is the submitter's university and the coordinates lie elsewhere;
* a sample of the sea lies, by its coordinates, more than 200 nautical miles from the country, or a named lake is in another country;
* the region or the text names another place in so many words.

Coordinates on land that contradict the country change nothing else: in the records looked up at the source the
country was right and the coordinates were those of the sequencing centre or of another sample.
"""

from __future__ import annotations

import math
import re
from functools import lru_cache
from typing import Any, Mapping

from place_from_coordinates import SEAS, distance_to, place_at, read_coordinates

METHOD_REGION = "own_entry_of_the_region"
METHOD_PLACE = "place_shown_by_the_record"


def _rx(pattern: str) -> re.Pattern[str]:
    return re.compile(pattern, re.IGNORECASE)


_OWN_ENTRY = {
    "China": ((r"\bhong ?kong\b", "Hong Kong"), (r"\bmaca[uo]\b", "Macau"), (r"\btaiwan\b|\bnew taipei\b", "Taiwan")),
    "United States": ((r"^\W*(?:.*, *)?puerto rico\b", "Puerto Rico"), (r"^guam\b", "Guam"), (r"^virgin islands\b", "Virgin Islands"), (r"^american samoa\b", "American Samoa"), (r"^saint kitts$", "Saint Kitts and Nevis")),
    "Norway": ((r"\bsvalbard\b|\bspitsbergen\b", "Svalbard"),),
    "Denmark": ((r"\bgreenland\b", "Greenland"), (r"\bfaroe\b", "Faroe Islands")),
    "France": ((r"\br[eé]union\b", "Reunion"), (r"\bmartinique\b", "Martinique"), (r"\bguadeloupe\b", "Guadeloupe"), (r"\btahiti\b", "French Polynesia"),
               (r"\b(?:new|nouvelle) cal[eé]donia?e?\b", "New Caledonia"), (r"^st\. martin$", "Saint Martin"), (r"\bkerguelen\b|\bamsterdam island\b|\bsaint-paul island\b", "French Southern and Antarctic Lands")),
    "Israel": ((r"\bwest bank\b|\bgaza\b|\bpalestine\b", "Palestine"),),
    "United Kingdom": ((r"\bguernsey\b", "Guernsey"), (r"\bisle of jersey\b", "Jersey"), (r"^dublin\b|\birish republic\b", "Ireland")),
    "Micronesia": ((r"\bsaipan\b", "Northern Mariana Islands"),),
    "Ireland": ((r"^northern ireland\b|\bbelfast\b", "United Kingdom"),),
    "Republic of the Congo": ((r"\bkinshasa\b|\blwiro\b", "Democratic Republic of the Congo"),),
    "Chile": ((r"\bantarctica\b", "Antarctica"),), "Argentina": ((r"^antarctica\b", "Antarctica"),),
    "Antarctica": ((r"^mariana trench$", "Pacific Ocean"),),
    "Niger": ((r"\bdelta, ?nigeria\b", "Nigeria"),),
}
_OWN_ENTRY = {country: tuple((_rx(pattern), place) for pattern, place in rules) for country, rules in _OWN_ENTRY.items()}
_OWN_ENTRY["China"] += ((_rx(r"\bantarctica\b"), "Antarctica"), (_rx(r"\bsouthwest indian ocean\b"), "Indian Ocean"), (_rx(r"^jeollabuk-do$"), "South Korea"))
_NOT_THE_REGION = _rx(r"\bex\b|\bimport|\bnear\b")
# Own entries that coordinates alone can show. The border of Hong Kong is too close to the city of Shenzhen for that.
_ISLANDS = {
    "United States": {"Puerto Rico", "Guam", "Virgin Islands", "American Samoa", "Northern Mariana Islands"}, "Norway": {"Svalbard"}, "Denmark": {"Greenland", "Faroe Islands"}, "China": {"Taiwan"},
    "France": {"Reunion", "Martinique", "Guadeloupe", "French Polynesia", "New Caledonia", "Saint Martin", "Mayotte", "French Guiana", "French Southern and Antarctic Lands"},
}

# Places submitted instead of a country.
_SUBMITTED = tuple((_rx(pattern), place) for pattern, place in (
    (r"^borneo: ulu temburong\b", "Brunei"), (r"^saint helena$", "Saint Helena"), (r"^ross sea$", "Southern Ocean"), (r"^mid okinawa trough$|^spratly islands$", "Pacific Ocean"),
    (r"^suburb of beijing$", "China"), (r"^calgary \[canada\]$", "Canada"), (r"\bshimoda, shizuoka$", "Japan"), (r"\bcaraz, ancash$", "Peru"),
))
_KWAZULU_NATAL = (_rx(r"\bTKK_04_\d+"), _rx(r"hospital|clinic|catherine booth|church of scotland"))

# Text of records that give no country. Only wording that says where the sample was taken.
_TEXT = tuple((_rx(pattern), place) for pattern, place in (
    (r"\boriginating from sources in the uk\b|\bfrom uk taken from\b|\barchived uk soil\b|\blocations across the south of england\b|country=\"united kingdom\"|^scotland$", "United Kingdom"),
    (r"cystic fibrosis(?: isolate)?;(?: [a-z ]+,)? uk\b|\benvironmental; manchester, uk\b", "United Kingdom"), (r"cystic fibrosis; prague\b", "Czech Republic"), (r"cystic fibrosis; canada\b", "Canada"), (r"cystic fibrosis; usa\b", "United States"),
    (r"\bcaney fork river in central tennessee\b|\bcolumbia river estuary\b|\bpensecola beach sands\b|\blos angeles, ca$|^soil with decomposing organic matter, idaho$|\byellowstone national park\b|\boak ridge integrated field\b"
     r"|\bfrom rifle co\b|\bsoldier beetle, .*maryland$|\bkasitsna bay, alaska$|\bweld county, colorado\b|\bhot creek, california\b|\basinus, california\b|\bcoriaceus, california$|\bchild, washington, dc$|^hybrid plum, georgia$|^mono lake$|^chesapeake bay$|\blake washington\b"
     r"|\bcalifornia at davis in davis\b|\bdavis, ca during\b", "United States"),
    (r"\bcollection country: mexico\b", "Mexico"), (r"\bshanxi, china$|^china: (?:shantou|weihai)$|^heilongjiang province$", "China"), (r"\biberian pyrite belt\b|\btinto river, spain\b|\btarragona, spain\b", "Spain"),
    (r"\bdanish slaughterhouse\b", "Denmark"), (r"\bpitch lake, trinidad\b", "Trinidad and Tobago"), (r"\bbologna \(italy\)|\brice paddy field \(vercelli\)", "Italy"), (r"\bred sea coast of saudi arabia\b", "Saudi Arabia"),
    (r"\bsawmill, southern finland$", "Finland"), (r"\bkerala \(india\)|^lonar lake$", "India"), (r"\bfrench guiana clinical isolate\b", "French Guiana"), (r"\bjeju island in korea\b", "South Korea"),
    (r"\bin toyama prefecture$", "Japan"), (r"\bplant in hamburg$", "Germany"), (r"\bhermans carriage rotterdam\b", "Netherlands"), (r"\batacama desert near\b", "Chile"), (r"\bfrom tomsk region\b", "Russia"),
    (r"\bsouthwest indian ocean\b|\b(?:southwest|central) indian ridge\b", "Indian Ocean"), (r"\bon the east pacific rise\b|^equatorial pacific\b|\bin the mariana trench$|\bsouth pacific gyre$|^lava rock from solomon sea$", "Pacific Ocean"),
    (r"^sargasso sea$", "Atlantic Ocean"), (r"\bfrom the ross sea$", "Southern Ocean"), (r"\bjapan trench, off sanriku\b", "Pacific Ocean"),
))
# A country read out of a name, an institute or a journey.
_ONLY_A_NAME = _rx(
    r"\b(?:lactobacillus|streptomyces|catenuloplanes) (?:mali|niger)\b|\bmassilia antarctica\b|\bserovar (?:uganda|panama|kenya)\b|\bchina general microbiological\b|\bimported to canada\b|\bproficiency test, organized by\b"
)
_READ_WRONGLY = tuple((_rx(pattern), place) for pattern, place in (
    (r"^gulf of mexico$", "Atlantic Ocean"), (r"\bbelfast ireland$", "United Kingdom"), (r"^seawater off the coast of georgia$", "United States"), (r"\bprimorski region of the former ussr\b", "Soviet Union"),
))

_MARINE = _rx(r"\bmarine\b|\bsea ?water\b|\bsea\b|\bocean\b|\bhydrothermal\b|\bpelagic")
_LAKES = tuple((_rx(pattern), countries, place) for pattern, countries, place in (
    (r"\bLake (?:Greifensee|Thun)\b", {"Austria", "Czech Republic"}, "Switzerland"), (r"\bLake Traunsee\b", {"Switzerland"}, "Austria"),
))
_INLAND = _rx(r"\blake\b|\briver|\bpond\b|\bsoil\b|\bplant\b|\btermite|\bhomo sapiens\b|\bgut\b")
_CAMPUS = _rx(r"\buniversi[td]|\bunc charlotte\b")
_FAR_AT_SEA_KM = 370.0  # 200 nautical miles, where the waters of a country end
_ELSEWHERE_KM = 60.0
_ANOTHER_OCEAN_KM = 3000.0


@lru_cache(maxsize=100_000)
def _elsewhere(country: str, coordinates: str) -> tuple[str, float]:
    """The place of the coordinates and its distance from the country, unless a slip of the pen explains it."""
    point = read_coordinates(coordinates)
    if not point:
        return "", 0.0
    north, east = point
    place = place_at(north, east)
    if not place or place == country:
        return "", 0.0
    distance = distance_to(country, north, east)
    if distance is None or distance <= _ELSEWHERE_KM:
        return "", 0.0
    turned = [(-north, east), (north, -east), (-north, -east)]
    if abs(east) <= 90:
        turned += [(a * east, b * north) for a in (1, -1) for b in (1, -1)]
    if any((distance_to(country, *other) or 0.0) <= _ELSEWHERE_KM for other in turned):
        return "", 0.0
    return place, distance


def _words(row: Mapping[str, Any], *columns: str) -> list[str]:
    return [re.sub(r"\s+", " ", str(row.get(column) or "")).strip() for column in columns]


def corrected_place(row: Mapping[str, Any], country: str, source: str) -> tuple[str, str] | None:
    """(place, method), ("", method) to take a country away, or None when the country stands."""
    submitted = _words(row, "Submitted Geographic Location")[0] or _words(row, "Geographic Location")[0]
    region = submitted.split(":", 1)[1].strip() if ":" in submitted else ""
    coordinates = _words(row, "Submitted Latitude Longitude")[0]
    if source not in {"", "Country", "Geographic Location", "Submitted Latitude Longitude"}:
        text = _words(row, source)[0]
        for pattern, place in _READ_WRONGLY:
            if pattern.search(text):
                return (place, METHOD_PLACE) if place != country else None
        return ("", METHOD_PLACE) if _ONLY_A_NAME.search(text) else None
    if not country:
        for pattern, place in _SUBMITTED:
            if pattern.search(submitted):
                return place, METHOD_PLACE
        if _KWAZULU_NATAL[0].search(" ".join(_words(row, "BioSample Title"))) and _KWAZULU_NATAL[1].search(submitted):
            return "South Africa", METHOD_PLACE
        texts = _words(row, "Isolation Source", "Sample Type", "Isolation Site", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium", "BioSample Description", "BioSample Title")
        return next(((place, METHOD_PLACE) for text in texts if text for pattern, place in _TEXT if pattern.search(text)), None)
    if source == "Submitted Latitude Longitude":
        return None
    if region and not _NOT_THE_REGION.search(region):
        for pattern, place in _OWN_ENTRY.get(country, ()):
            if pattern.search(region):
                return place, METHOD_REGION
    lake = " | ".join(_words(row, "Isolation Source", "BioSample Title", "BioSample Description")) if not region else ""
    for pattern, countries, place in _LAKES:
        if country in countries and pattern.search(lake):
            return place, METHOD_PLACE
    if not coordinates or country in SEAS:
        return None
    place, distance = _elsewhere(country, coordinates)
    if not place:
        return None
    if place in _ISLANDS.get(country, ()):
        return place, METHOD_REGION
    if _CAMPUS.search(region) or (country, place) in {("Saint Lucia", "Australia"), ("Republic of the Congo", "Democratic Republic of the Congo")}:
        point = read_coordinates(coordinates)
        reef = place in SEAS and point and (distance_to("Australia", *point) or 0.0) < 100  # Heron Island and the like are not on the map
        return "Australia" if reef else place, METHOD_PLACE
    setting = " | ".join(_words(row, "Isolation Source", "Environment (Broad Scale)", "Environment (Local Scale)", "Environment Medium", "Host"))
    if place in SEAS and distance > (_ANOTHER_OCEAN_KM if region else math.inf) and not _CAMPUS.search(region):
        return None  # The named region shows that the coordinates are wrong.
    if place in SEAS and distance > _FAR_AT_SEA_KM and _MARINE.search(setting) and not _INLAND.search(setting):
        return place, METHOD_PLACE
    return None
