"""python -m recon.knowledge {build,search,eval}"""

from __future__ import annotations

import argparse
import json
import sys

from dotenv import load_dotenv

from recon.config import load_settings


def main(argv: list[str] | None = None) -> int:
    load_dotenv()
    settings = load_settings()
    parser = argparse.ArgumentParser(prog="python -m recon.knowledge")
    sub = parser.add_subparsers(dest="command", required=True)
    sub.add_parser("build", help="embed the corpus into KNOWLEDGE_DB_PATH (data/knowledge.duckdb)")
    s = sub.add_parser("search", help="search the index")
    s.add_argument("query")
    s.add_argument("-k", type=int, default=4)
    sub.add_parser("eval", help="the retrieval eval: recall@4 and MRR on the labelled queries (no API calls)")
    args = parser.parse_args(argv)

    from recon.knowledge.index import FastEmbedder, KnowledgeBase, build_index

    if args.command == "build":
        meta = build_index(settings.knowledge_db_path, FastEmbedder())
        print(f"wrote {settings.knowledge_db_path}: {json.dumps(meta)}")
        return 0
    kb = KnowledgeBase(settings.knowledge_db_path)
    try:
        if args.command == "search":
            for h in kb.search(args.query, args.k):
                print(f"{h.score:.4f}  {h.source_id}\n        {h.text.splitlines()[0]}")
        else:
            from recon.knowledge.retrieval_eval import report, run_retrieval_eval

            print(report(run_retrieval_eval(kb)))
    finally:
        kb.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
