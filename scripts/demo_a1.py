"""Readable demo of the three A1 functions:  python scripts/demo_a1.py sample_texts/alice_in_wonderland.txt"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "app"))
from textanalysis.analysis import word_frequency, sentence_start_words, sentence_length_stats

f = sys.argv[1]
print(f"File: {f}\n")
print("word_frequency(f)  - top 15 of 50, stop words excluded")
for i, w in enumerate(word_frequency(f)[:15], 1):
    print(f"  {i:2}. {w['word']:<12}{w['count']:>6}")
print("\nsentence_start_words(f)  - top 10 of 30")
for i, w in enumerate(sentence_start_words(f)[:10], 1):
    print(f"  {i:2}. {w['word']:<12}{w['count']:>6}")
s = sentence_length_stats(f)
print("\nsentence_length_stats(f)")
print(f"  sentences : {s['sentence_count']}\n  mean      : {s['mean']} words\n  median    : {s['median']} words\n  std dev   : {s['std_dev']} words")
