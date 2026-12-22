"""The retrieval corpus (Slice 13): the runbook, the discovery notes and the synthetic past case notes, in chunks.

Chunking is plain and deterministic: split each document at its level-2 headings, then pack whole paragraphs
(a table or a code block stays in one piece) into chunks of at most MAX_WORDS words. Every chunk keeps its
document and heading in its text, so a chunk read on its own says where it came from. Past case notes are one
chunk each. Source IDs are stable: runbook:4-agent-quality-drop#2, discovery:what-hurts, case:PC-017.
"""

from __future__ import annotations

import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
DOCUMENTS = (("runbook", REPO / "docs" / "RUNBOOK.md"), ("discovery", REPO / "docs" / "DISCOVERY.md"),
             ("case", REPO / "knowledge" / "PAST_CASES.md"))
MAX_WORDS = 160
MIN_TAIL_WORDS = 30
SOURCE_ID_PATTERN = r"^(runbook|discovery|case):[A-Za-z0-9-]+(#\d+)?$"


@dataclass(frozen=True)
class Chunk:
    source_id: str
    doc: str
    heading: str
    text: str  # what is embedded and returned: "<Document> > <heading>\n\n<body>"


def slug(heading: str) -> str:
    return re.sub(r"[^a-z0-9]+", "-", heading.lower()).strip("-")


def _blocks(body: str) -> list[str]:
    """Paragraphs, with fenced code blocks and tables kept whole."""
    blocks, current, in_code = [], [], False
    for line in body.splitlines():
        if line.strip().startswith("```"):
            in_code = not in_code
        if not line.strip() and not in_code:
            if current:
                blocks.append("\n".join(current))
                current = []
            continue
        current.append(line)
    if current:
        blocks.append("\n".join(current))
    return blocks


def _pack(blocks: list[str], max_words: int) -> list[str]:
    chunks, current, words = [], [], 0
    for block in blocks:
        n = len(block.split())
        if current and words + n > max_words:
            chunks.append("\n\n".join(current))
            current, words = [], 0
        current.append(block)
        words += n
    if current:
        tail = "\n\n".join(current)
        if chunks and words < MIN_TAIL_WORDS:  # a few trailing words read better with what came before
            chunks[-1] += "\n\n" + tail
        else:
            chunks.append(tail)
    return chunks


def _sections(text: str) -> list[tuple[str, str]]:
    """(heading, body) at level-2 headings; the text before the first one is the intro."""
    title_match = re.match(r"#\s+(.+)", text)
    parts = re.split(r"^##\s+(.+)$", text, flags=re.M)
    intro = re.sub(r"^#\s+.+\n", "", parts[0]).strip()
    out = [("intro", intro)] if intro else []
    out += [(parts[i].strip(), parts[i + 1].strip()) for i in range(1, len(parts), 2)]
    return [(h, b) for h, b in out if b] if title_match else out


def chunk_document(doc: str, text: str, max_words: int = MAX_WORDS) -> list[Chunk]:
    title = re.match(r"#\s+(.+)", text)
    title = title.group(1).strip() if title else doc
    chunks = []
    for heading, body in _sections(text):
        if doc == "case":
            if heading == "intro":
                continue  # the corpus's own disclaimer, not a case
            case_id = heading.split()[0]
            chunks.append(Chunk(f"case:{case_id}", doc, heading, f"Past resolved case {heading}\n\n{body}"))
            continue
        pieces = _pack(_blocks(body), max_words)
        base = f"{doc}:{slug(heading)}"
        for i, piece in enumerate(pieces, start=1):
            sid = base if len(pieces) == 1 else f"{base}#{i}"
            chunks.append(Chunk(sid, doc, heading, f"{title} > {heading}\n\n{piece}"))
    return chunks


def load_corpus(documents=DOCUMENTS) -> list[Chunk]:
    chunks = [c for doc, path in documents for c in chunk_document(doc, Path(path).read_text(encoding="utf-8"))]
    ids = [c.source_id for c in chunks]
    duplicates = {i for i in ids if ids.count(i) > 1}
    if duplicates:
        raise ValueError(f"duplicate source IDs in the corpus: {sorted(duplicates)}")
    return chunks


def corpus_hash(chunks: list[Chunk]) -> str:
    h = hashlib.sha256()
    for c in chunks:
        h.update(f"{c.source_id}\0{c.text}\n".encode())
    return h.hexdigest()[:16]
