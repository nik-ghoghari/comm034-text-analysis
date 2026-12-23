"""A1 - text analysis functions.

Three public functions take the *name of a text file*:

    word_frequency(filename, n=50)        -> top-n non stop-words
    sentence_start_words(filename, n=30)  -> top-n sentence-opening words
    sentence_length_stats(filename)       -> mean / median / standard deviation

Each public function is a thin wrapper that reads the file and delegates to a
``*_from_text`` twin.  The twins let the cloud code analyse bytes that arrive
over HTTP or from Cloud Storage without touching the local disk.
"""
from __future__ import annotations

import re
import statistics
from collections import Counter
from pathlib import Path

# 153-word standard English stop-word list (modelled on NLTK's).  The brief's "Figure 1" is
# not present in the supplied Word file, so replace this set if the lecturer's
# list differs.
STOP_WORDS = frozenset("""
i me my myself we our ours ourselves you your yours yourself yourselves he him
his himself she her hers herself it its itself they them their theirs themselves
what which who whom this that these those am is are was were be been being have
has had having do does did doing a an the and but if or because as until while of
at by for with about against between into through during before after above below
to from up down in out on off over under again further then once here there when
where why how all any both each few more most other some such no nor not only own
same so than too very s t can will just don should now d ll m o re ve y ain aren
couldn didn doesn hadn hasn haven isn ma mightn mustn needn shan shouldn wasn
weren won wouldn
""".split())

# A "word" is a run of letters, optionally with an internal apostrophe
# (don't, o'clock).  Digits and bare punctuation are ignored.
_WORD_RE = re.compile(r"[a-z]+(?:['\u2019][a-z]+)?")

# Abbreviations whose full stop must NOT end a sentence.
_ABBREV = ("mr", "mrs", "ms", "dr", "st", "prof", "sr", "jr", "mt", "vs", "etc",
           "no", "capt", "col", "gen", "lt", "rev", "hon")
_ABBREV_RE = re.compile(r"\b(" + "|".join(_ABBREV) + r")\.", re.IGNORECASE)
_DOT = "\u0001"  # placeholder that hides protected full stops

# A sentence ends at . ! or ? (plus closing quotes/brackets) followed by
# whitespace.  Blank lines (paragraph breaks) are also boundaries, which stops
# headings and verse running into the next sentence.
_SENT_END = re.compile(r"(?<=[.!?])[\"'\u201d\u2019)\]]*\s+")
_PARA_SPLIT = re.compile(r"\n\s*\n")


def read_text(filename: str | Path) -> str:
    """Read a text file as UTF-8, replacing undecodable bytes."""
    return Path(filename).read_bytes().decode("utf-8", errors="replace")


def tokenise(text: str) -> list[str]:
    """Lower-cased word tokens."""
    return [w.replace("\u2019", "'") for w in _WORD_RE.findall(text.lower())]


def split_sentences(text: str) -> list[str]:
    """Split text into sentences using punctuation rules (no external NLP)."""
    sentences: list[str] = []
    for para in _PARA_SPLIT.split(text.replace("\r\n", "\n")):
        para = " ".join(para.split())            # un-wrap hard-wrapped lines
        if not para:
            continue
        para = _ABBREV_RE.sub(lambda m: m.group(1) + _DOT, para)
        for s in _SENT_END.split(para):
            s = s.replace(_DOT, ".").strip()
            if s:
                sentences.append(s)
    return sentences


def _ranked(counter: Counter, n: int) -> list[dict]:
    # Sort by count descending, then alphabetically, so ties are deterministic.
    items = sorted(counter.items(), key=lambda kv: (-kv[1], kv[0]))[:n]
    return [{"word": w, "count": c} for w, c in items]


# ---------------------------------------------------------------- *_from_text
def word_frequency_from_text(text: str, n: int = 50) -> list[dict]:
    counts = Counter(w for w in tokenise(text) if w not in STOP_WORDS)
    return _ranked(counts, n)


def sentence_start_words_from_text(text: str, n: int = 30) -> list[dict]:
    starts = Counter()
    for sentence in split_sentences(text):
        words = tokenise(sentence)
        if words:
            starts[words[0]] += 1   # stop words are kept: "the" opening a sentence is informative
    return _ranked(starts, n)


def sentence_length_stats_from_text(text: str) -> dict:
    lengths = [len(tokenise(s)) for s in split_sentences(text)]
    lengths = [x for x in lengths if x > 0]   # drop sentences with no words (e.g. "* * *")
    if not lengths:
        return {"sentence_count": 0, "mean": 0.0, "median": 0.0, "std_dev": 0.0}
    return {
        "sentence_count": len(lengths),
        "mean": round(statistics.fmean(lengths), 3),
        "median": float(statistics.median(lengths)),
        # population SD: the sentences ARE the whole population being described
        "std_dev": round(statistics.pstdev(lengths), 3),
    }


# ------------------------------------------------- public API (take a filename)
def word_frequency(filename: str, n: int = 50) -> list[dict]:
    """Top ``n`` most frequent words, excluding stop words."""
    return word_frequency_from_text(read_text(filename), n)


def sentence_start_words(filename: str, n: int = 30) -> list[dict]:
    """Top ``n`` most frequent words that start a sentence."""
    return sentence_start_words_from_text(read_text(filename), n)


def sentence_length_stats(filename: str) -> dict:
    """Mean, median and standard deviation of sentence length (in words)."""
    return sentence_length_stats_from_text(read_text(filename))


# Registry used by the cloud code: analysis name -> function(text)
ANALYSES = {
    "word_freq": word_frequency_from_text,
    "start_words": sentence_start_words_from_text,
    "sentence_stats": sentence_length_stats_from_text,
}
ALL_ANALYSES = tuple(ANALYSES)


def run_analyses(text: str, names) -> dict:
    """Run the named analyses on ``text``; unknown names raise ValueError."""
    unknown = [n for n in names if n not in ANALYSES]
    if unknown:
        raise ValueError(f"unknown analysis: {', '.join(unknown)}; choose from {', '.join(ALL_ANALYSES)}")
    return {n: ANALYSES[n](text) for n in names}


if __name__ == "__main__":
    import json, sys
    f = sys.argv[1]
    print(json.dumps({"word_freq": word_frequency(f)[:10], "start_words": sentence_start_words(f)[:10],
                      "sentence_stats": sentence_length_stats(f)}, indent=2))
