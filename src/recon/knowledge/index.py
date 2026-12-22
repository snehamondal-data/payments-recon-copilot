"""The knowledge index (Slice 13): local embeddings in a DuckDB file, searched by cosine similarity.

  python -m recon.knowledge build          # embed the corpus into data/knowledge.duckdb (KNOWLEDGE_DB_PATH)
  python -m recon.knowledge search "..."   # try a query

Free and local only: sentence-transformers/all-MiniLM-L6-v2 through fastembed (ONNX on the CPU, no torch, no API),
downloaded once into data/models. About 70 chunks, so a plain list_cosine_similarity scan is exact and takes
milliseconds; DuckDB's vss extension (an HNSW index) would only help at a much larger scale, and loading an
extension needs external access, which the agent's read-only connection switches off.

Search is deterministic: scores are rounded to 4 decimals and ties are broken by source ID, so the same query
returns byte-identical records in process and through the MCP server.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

import duckdb

from recon.copilot.tools import open_read_only
from recon.knowledge.corpus import Chunk, corpus_hash, load_corpus

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
DIMENSIONS = 384
MODEL_CACHE = Path(os.environ.get("KNOWLEDGE_MODEL_CACHE", "data/models"))
SCORE_DECIMALS = 4
MAX_K = 8


class Embedder(Protocol):
    name: str
    dimensions: int

    def embed(self, texts: Sequence[str]) -> list[list[float]]: ...


class FastEmbedder:
    """all-MiniLM-L6-v2 on the CPU. Loaded lazily, once per process."""

    name = MODEL_NAME
    dimensions = DIMENSIONS

    def __init__(self, cache_dir: Path = MODEL_CACHE):
        self.cache_dir = Path(cache_dir)
        self._model = None

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        if self._model is None:
            from fastembed import TextEmbedding

            self._model = TextEmbedding(MODEL_NAME, cache_dir=str(self.cache_dir), threads=1)
        return [[float(x) for x in v] for v in self._model.embed(list(texts))]


class HashingEmbedder:
    """For tests only: a deterministic bag-of-words hash, no model download. Never used by the copilot."""

    name = "test-hashing"
    dimensions = 64

    def embed(self, texts: Sequence[str]) -> list[list[float]]:
        out = []
        for text in texts:
            v = [0.0] * self.dimensions
            for word in text.lower().split():
                v[int(hashlib.md5(word.strip(".,:;()`*").encode()).hexdigest(), 16) % self.dimensions] += 1.0
            out.append(v)
        return out


def build_index(path: Path, embedder: Embedder, chunks: list[Chunk] | None = None) -> dict[str, Any]:
    """Write a fresh index file. The agent only ever opens it read-only."""
    chunks = chunks if chunks is not None else load_corpus()
    vectors = embedder.embed([c.text for c in chunks])
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".building")
    tmp.unlink(missing_ok=True)
    con = duckdb.connect(str(tmp))
    try:
        con.execute(f"""CREATE TABLE chunks (source_id VARCHAR PRIMARY KEY, doc VARCHAR NOT NULL, heading VARCHAR NOT NULL,
                        text VARCHAR NOT NULL, embedding FLOAT[{embedder.dimensions}] NOT NULL)""")
        con.executemany("INSERT INTO chunks VALUES (?, ?, ?, ?, ?)",
                        [(c.source_id, c.doc, c.heading, c.text, v) for c, v in zip(chunks, vectors)])
        con.execute("CREATE TABLE index_meta (model VARCHAR, dimensions INTEGER, chunks INTEGER, corpus_sha VARCHAR)")
        meta = {"model": embedder.name, "dimensions": embedder.dimensions, "chunks": len(chunks),
                "corpus_sha": corpus_hash(chunks)}
        con.execute("INSERT INTO index_meta VALUES (?, ?, ?, ?)", list(meta.values()))
    finally:
        con.close()
    tmp.replace(path)
    return meta


@dataclass(frozen=True)
class Hit:
    source_id: str
    doc: str
    heading: str
    text: str
    score: float

    def record(self) -> dict[str, Any]:
        """The tool's record: record_id is the source ID the agent cites in `sources`."""
        return {"record_id": self.source_id, "source": self.doc, "heading": self.heading, "score": self.score,
                "text": self.text}


class KnowledgeBase:
    """Read-only search over the index. Refuses an index built with a different embedder."""

    def __init__(self, path: Path, embedder: Embedder | None = None):
        path = Path(path)
        if not path.exists():
            raise FileNotFoundError(f"no knowledge index at {path}: run python -m recon.knowledge build")
        self.path = path
        self.con = open_read_only(path)
        self.meta = dict(zip(("model", "dimensions", "chunks", "corpus_sha"),
                             self.con.execute("SELECT * FROM index_meta").fetchone()))
        self.embedder = embedder or FastEmbedder()
        if self.embedder.name != self.meta["model"]:
            self.con.close()
            raise ValueError(f"{path} was built with {self.meta['model']}, not {self.embedder.name}")

    def close(self) -> None:
        self.con.close()

    def search(self, query: str, k: int = 4) -> list[Hit]:
        k = max(1, min(int(k), MAX_K))
        [vector] = self.embedder.embed([query])
        rows = self.con.execute(f"""
            SELECT source_id, doc, heading, text,
                   round(list_cosine_similarity(embedding, ?::FLOAT[{self.meta['dimensions']}]), {SCORE_DECIMALS}) AS score
            FROM chunks ORDER BY score DESC, source_id LIMIT ?""", (vector, k)).fetchall()
        return [Hit(*r[:4], round(float(r[4]), SCORE_DECIMALS)) for r in rows]
