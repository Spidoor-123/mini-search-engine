"""Tokenizer, query parser and snippets."""

import html
import re
from collections import Counter
from dataclasses import dataclass
from functools import lru_cache

import Stemmer

# Letters and digits in any script; underscores and punctuation separate tokens.
TOKEN = re.compile(r"[^\W_]+")
QUERY_PART = re.compile(r'"([^"]*)"|([^\s"]+)')
MAX_QUERY_TERMS = 32

STOPWORDS = frozenset(
    "a an and are as at be but by for from has have he in is it its of on or she that the their "
    "they this to was we were which will with you".split()
)


def tokenize(text: str) -> list[str]:
    return TOKEN.findall(text.lower())


def stem_all(words: list[str]) -> list[str]:
    """Reduce English words to their stem: connect, connected and connection become connect."""
    return Stemmer.Stemmer("english").stemWords(words)  # stemmers are not thread-safe


@lru_cache(maxsize=10_000)
def stem(word: str) -> str:
    return stem_all([word])[0]


@dataclass(frozen=True)
class Query:
    terms: tuple[str, ...]  # optional terms: each one adds to the score
    phrases: tuple[tuple[str, ...], ...]  # required: the words must appear next to each other
    canonical: str  # normalized text, used for cache keys and suggestions

    @property
    def scoring_terms(self) -> tuple[str, ...]:
        return tuple(dict.fromkeys(self.terms + tuple(t for p in self.phrases for t in p)))


def parse_query(raw: str) -> Query:
    """Bare words are ranked OR terms; "quoted words" are phrases that must match."""
    terms: list[str] = []
    phrases: list[tuple[str, ...]] = []
    canonical: list[str] = []
    budget = MAX_QUERY_TERMS
    for quoted, word in QUERY_PART.findall(raw):
        tokens = tokenize(quoted or word)[:budget]
        budget -= len(tokens)
        if not tokens:
            continue
        if quoted:
            phrases.append(tuple(tokens))
            canonical.append('"' + " ".join(tokens) + '"')
        else:
            terms += tokens
            canonical += tokens
    # Stopwords only cost time next to a meaningful term, but "it is" alone must still work.
    content = [t for t in terms if t not in STOPWORDS]
    if content or phrases:
        terms = content
    return Query(tuple(dict.fromkeys(terms)), tuple(phrases), " ".join(canonical))


def snippet_html(text: str, terms: tuple[str, ...], width: int = 220) -> str:
    """Pick the window covering the most distinct terms. Output is escaped, with <mark> tags."""
    if not terms:
        return html.escape(text[:width])
    pattern = re.compile(
        r"(?<![^\W_])(?:" + "|".join(map(re.escape, terms)) + r")(?![^\W_])", re.IGNORECASE
    )
    matches = []
    for m in pattern.finditer(text):
        matches.append((m.start(), m.end(), m[0].lower()))
        if len(matches) == 30:
            break
    start = best = end = 0
    inside: Counter[str] = Counter()  # terms in the window that begins at match m
    for first, _, term in matches:
        while end < len(matches) and matches[end][1] <= first + width - 40:
            inside[matches[end][2]] += 1
            end += 1
        if len(inside) > best:
            best, start = len(inside), max(0, first - 40)
        inside[term] -= 1
        if inside[term] <= 0:
            del inside[term]
    if start:  # begin on a word boundary
        space = text.find(" ", start, start + 40)
        start = space + 1 if space != -1 else start
    window = text[start : start + width]
    out, last = [], 0
    for m in pattern.finditer(window):
        out += [html.escape(window[last : m.start()]), "<mark>", html.escape(m[0]), "</mark>"]
        last = m.end()
    out.append(html.escape(window[last:]))
    prefix = "… " if start else ""
    return prefix + "".join(out) + (" …" if start + width < len(text) else "")
