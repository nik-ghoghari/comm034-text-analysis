import pytest
from textanalysis import analysis as a

TEXT = "The cat sat. The dog barked! Did the cat run? Mr. Smith said no.\n\nA new paragraph begins here."

def test_word_frequency_excludes_stop_words_and_ranks_ties_alphabetically():
    r = a.word_frequency_from_text(TEXT)
    assert r[0] == {"word": "cat", "count": 2}
    assert all(w["word"] not in a.STOP_WORDS for w in r)
    ties = [w["word"] for w in r if w["count"] == 1]
    assert ties == sorted(ties)

def test_top_n_is_respected():
    big = " ".join(f"word{chr(97+i)}" for i in range(26))   # tokens need letters only
    assert len(a.word_frequency_from_text("alpha beta gamma delta. " * 3, n=2)) == 2

def test_sentence_splitting_handles_abbreviations_and_paragraphs():
    s = a.split_sentences(TEXT)
    assert "Mr. Smith said no." in s
    assert s[-1] == "A new paragraph begins here."
    assert len(s) == 5

def test_start_words_keep_stop_words():
    r = a.sentence_start_words_from_text(TEXT)
    assert r[0] == {"word": "the", "count": 2}

def test_sentence_length_stats():
    st = a.sentence_length_stats_from_text("One two three. Four five. Six.")
    assert st["sentence_count"] == 3
    assert st["mean"] == 2.0 and st["median"] == 2.0
    assert st["std_dev"] == pytest.approx(0.816, abs=1e-3)

def test_empty_text():
    assert a.sentence_length_stats_from_text("")["sentence_count"] == 0
    assert a.word_frequency_from_text("") == []

def test_public_functions_take_a_filename(tmp_path):
    p = tmp_path / "t.txt"; p.write_text(TEXT)
    assert a.word_frequency(str(p))[0]["word"] == "cat"
    assert a.sentence_start_words(str(p))[0]["word"] == "the"
    assert a.sentence_length_stats(str(p))["sentence_count"] == 5

def test_unknown_analysis_rejected():
    with pytest.raises(ValueError):
        a.run_analyses("hi", ["nope"])
