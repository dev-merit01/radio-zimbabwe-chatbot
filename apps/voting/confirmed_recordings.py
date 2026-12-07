"""Radio Zimbabwe's station-confirmed recording names and listener spellings."""
import re
import unicodedata
from difflib import SequenceMatcher
from functools import lru_cache

STATION = "radio_zimbabwe"
ISIBINDI = ("Godolude", "Isibindi Seliquor")
YADEUKA = ("King Alpha Kadiki", "Yadeuka Yadeuka")
NATIONAL_FM = "national_fm"
NATIONAL_YADEUKA = ("King Alpha", "Yadeuka Yadeuka")
# Match the title by itself or with a confirmed artist credit in either order.
# Requiring the complete expression keeps other King Alpha songs and versions distinct.
_SEP = r"(?:\W|_)*"
_CREDIT = rf"king{_SEP}al(?:ph|f)a(?:{_SEP}(?:aka{_SEP})?kadiki)?"
_TITLE = rf"yadeuka{_SEP}yadeuka"
NATIONAL_YADEUKA_PATTERN = rf"^{_SEP}(?:{_CREDIT}{_SEP}{_TITLE}|{_TITLE}(?:{_SEP}{_CREDIT})?){_SEP}$"
MUDODODO = ("Taruvinga Manjokota", "Mudododo")
NDAKAINAMATIRA = ("Gracewave.Zw", "Ndakainamatira Nyaya Iyoyi")
DAKA = ("JNR SPRAGGA", "DAKA")
NETWORK_RECORDINGS = (NDAKAINAMATIRA, DAKA)
DAKA_PATTERN = r"(^|\W|_)daka($|\W|_)"
CONFIRMED = (ISIBINDI, YADEUKA)


def compact(value):
    # Only ignore typography in the general catalogue. Preserve digits, credits,
    # disambiguators, diacritics and meaningful symbols such as + and &.
    return re.sub(r"[\s._'’]+", "", unicodedata.normalize("NFKC", value).casefold())


@lru_cache(maxsize=4096)
def network_name(text):
    if "ndakainamatira" in text.casefold():
        return NDAKAINAMATIRA
    if re.search(DAKA_PATTERN, text, re.IGNORECASE):
        return DAKA
    return None


@lru_cache(maxsize=4096)
def confirmed_name(text, station=STATION):
    network = network_name(text)
    if station == NATIONAL_FM and re.fullmatch(NATIONAL_YADEUKA_PATTERN, text, re.IGNORECASE):
        return NATIONAL_YADEUKA
    if network or station != STATION:
        return network
    if MUDODODO[1].casefold() in text.casefold():
        return MUDODODO
    return catalogue_confirmed_name(text)


@lru_cache(maxsize=4096)
def catalogue_confirmed_name(text):
    words = re.findall(r"[^\W_]+", text.casefold())
    joined = "".join(words)
    if "yadeuka" in joined:
        return YADEUKA
    if re.fullmatch(r"(?:king)?al(?:ph|f)a(?:r)?(?:aka)?kadiki|kingal(?:ph|f)a(?:r)?|kadiki", joined):
        return YADEUKA
    if len(words) in (3, 4) and words[0] == "king" and words[-1].startswith("k") and any(
        SequenceMatcher(None, joined, name).ratio() >= .88
        for name in ("kingalphakadiki", "kingalfaakakadiki")
    ):
        return YADEUKA
    if (len(words) == 1 and SequenceMatcher(None, joined, "godolude").ratio() >= .90):
        return ISIBINDI
    if joined == "godolude" or ("godolude" in joined and ("isibindi" in joined or "seliquor" in joined)):
        return ISIBINDI
    for i, word in enumerate(words):
        if word.startswith(("isi", "isbi")) or "isib" in word:
            for n in (1, 2, 3):
                phrase = "".join(words[i:i+n])
                if SequenceMatcher(None, phrase, "isibindiseliquor").ratio() >= .85:
                    return ISIBINDI
        if word.startswith("yad") and len(word) >= 5:
            near = SequenceMatcher(None, word, "yadeuka").ratio() >= .82
            doubled = SequenceMatcher(None, word, "yadeukayadeuka").ratio() >= .85
            if doubled or (near and (len(words) == 1 or "kadiki" in joined or "kingal" in joined
                                     or any(w.startswith("yad") for w in words[i+1:]))):
                return YADEUKA
    return None
