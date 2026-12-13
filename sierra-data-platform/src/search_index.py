"""Search index (Modules 03-04: "search supports discovery rather than business truth").

A small Elasticsearch-style engine built from scratch so every part is visible:
  * documents: supplier invoice lines, waste records, products, contract incidents
  * analyser: lower-case, accents removed, tokens; prefix matching for partial words
  * inverted index split into 3 SHARDS (by document id); a query goes to a coordinator,
    which asks every shard for its local top-k (BM25 with shard-local statistics, as
    Elasticsearch does by default) and merges the results
  * refresh: the index is rebuilt every 6 hours (00, 06, 12, 18), so it LAGS behind the
    truth tables. The demo shows a document that exists in the warehouse but cannot be
    found yet - discovery, not truth.

Run:  python src/search_index.py
"""
import json
import math
import re
import shutil
import unicodedata
from collections import Counter, defaultdict

import duckdb
import pandas as pd

import config as C

OUT = C.DATA / "search"
SHARDS = 3
REFRESH_HOURS = 6
K1, B = 1.2, 0.75


def analyse(text):
    text = unicodedata.normalize("NFKD", str(text).lower())
    text = "".join(ch for ch in text if not unicodedata.combining(ch))
    return re.findall(r"[a-z0-9][a-z0-9\-]*", text)


def documents():
    con = duckdb.connect(str(C.WAREHOUSE), read_only=True)
    inv = (C.LANDING / "invoices" / "*.csv").as_posix()
    docs = con.sql(f"""
        SELECT 'invoice' AS kind, invoice_id AS doc_key, venue_id,
               delivery_date::TIMESTAMP + INTERVAL 10 HOUR AS available_at,
               'Invoice ' || invoice_id || ' ' || f.supplier || ' ' || i.name || ' venue ' || venue_id || ' ' ||
               delivery_date || ' qty ' || round(f.qty, 2) || ' ' || f.unit || ' price ' || unit_price || ' total ' || total AS text
        FROM read_csv_auto('{inv}') f JOIN dim_ingredient i USING (ingredient_id)
        UNION ALL
        SELECT 'waste', 'W-' || venue_id || '-' || business_date || '-' || ingredient_id || '-' || row_number() OVER (),
               venue_id, recorded_at,
               'Waste ' || i.name || ' ' || round(fact_waste.qty, 2) || ' ' || fact_waste.unit || ' reason ' || reason || ' ' || shift ||
               ' venue ' || venue_id || ' ' || business_date || ' cost ' || round(waste_cost, 2)
        FROM fact_waste JOIN dim_ingredient i USING (ingredient_id)
        UNION ALL
        SELECT 'product', product_id, NULL, TIMESTAMP '2026-01-01', 'Product ' || product_id || ' ' || product_name || ' ' || brand
        FROM dim_product
        UNION ALL
        SELECT 'contract_incident', file_name, NULL, received_at,
               'Contract quarantine ' || file_name || ' ' || coalesce(violations_at_arrival, '') || ' CajaFacil ' || contract_status
        FROM file_registry WHERE contract_status <> 'accepted'""").df()
    docs = docs.reset_index(drop=True)
    docs["doc_id"] = docs.index
    docs["shard"] = docs.doc_id % SHARDS
    # the refresh that makes each document searchable: next multiple of 6 h after it became available
    t = pd.to_datetime(docs.available_at)
    docs["indexed_at"] = t.dt.floor(f"{REFRESH_HOURS}h") + pd.Timedelta(hours=REFRESH_HOURS)
    return docs


def build():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    docs = documents()
    postings = []
    for d in docs.itertuples():
        toks = analyse(d.text)
        for term, tf in Counter(toks).items():
            postings.append((term, d.doc_id, tf))
    post = pd.DataFrame(postings, columns=["term", "doc_id", "tf"])
    docs["length"] = docs.text.map(lambda s: len(analyse(s)))
    post = post.merge(docs[["doc_id", "shard"]], on="doc_id")
    for s in range(SHARDS):
        post[post.shard == s].drop(columns="shard").to_parquet(OUT / f"shard_{s}.parquet")
    docs.to_parquet(OUT / "docs.parquet")
    meta = dict(documents=len(docs), terms=int(post.term.nunique()), postings=len(post), shards=SHARDS,
                refresh_every_hours=REFRESH_HOURS, by_kind=docs.kind.value_counts().to_dict())
    (OUT / "meta.json").write_text(json.dumps(meta, indent=2))
    return meta


class SearchCluster:
    def __init__(self):
        self.docs = pd.read_parquet(OUT / "docs.parquet").set_index("doc_id")
        self.shards = [pd.read_parquet(OUT / f"shard_{s}.parquet") for s in range(SHARDS)]

    def _shard_search(self, s, terms, as_of, k):
        post, docs = self.shards[s], self.docs[self.docs.shard == s]
        visible = docs.index[docs.indexed_at <= as_of] if as_of is not None else docs.index
        post = post[post.doc_id.isin(visible)]
        n, avgdl = len(visible), docs.loc[visible].length.mean() if len(visible) else 1
        scores = defaultdict(float)
        for t in terms:
            hits = post[post.term.str.startswith(t)] if len(t) >= 3 else post[post.term == t]
            if hits.empty:
                continue
            df_ = hits.doc_id.nunique()
            idf = math.log(1 + (n - df_ + 0.5) / (df_ + 0.5))
            for h in hits.itertuples():
                dl = docs.at[h.doc_id, "length"]
                scores[h.doc_id] += idf * h.tf * (K1 + 1) / (h.tf + K1 * (1 - B + B * dl / avgdl))
        top = sorted(scores.items(), key=lambda x: -x[1])[:k]
        return [(doc, sc, s) for doc, sc in top]

    def search(self, query, as_of=None, k=10, kind=None):
        """Coordinator: fan out to every shard, merge the local top-k lists."""
        as_of = pd.Timestamp(as_of) if as_of is not None else None
        terms = analyse(query)
        hits = [h for s in range(SHARDS) for h in self._shard_search(s, terms, as_of, k * 3)]
        res = pd.DataFrame(hits, columns=["doc_id", "score", "shard"])
        if res.empty:
            return pd.DataFrame(columns=["doc_id", "score", "shard", "kind", "text", "venue_id", "available_at", "indexed_at"])
        res = res.join(self.docs[["kind", "text", "venue_id", "available_at", "indexed_at"]], on="doc_id")
        if kind:
            res = res[res.kind == kind]
        return res.sort_values("score", ascending=False).head(k)


def lag_demo():
    """A duplicate invoice delivered at 10:00 is in the warehouse, but the index only refreshes at 12:00."""
    cl = SearchCluster()
    q = "INV-V20-261120-ING04-R"
    truth = duckdb.connect().execute(
        f"SELECT count(*) FROM read_csv_auto('{(C.LANDING / 'invoices' / '*.csv').as_posix()}') WHERE invoice_id = ?",
        [q]).fetchall()[0][0]
    out = []
    for t in ["2026-11-20 11:00", "2026-11-20 12:00"]:
        r = cl.search(q, as_of=t, k=3)
        out.append(dict(as_of=t, in_warehouse=int(truth), found_by_search=int(r.text.str.contains(q).sum())))
    (OUT / "lag_demo.json").write_text(json.dumps(out, indent=2))
    return out


if __name__ == "__main__":
    print(build())
    cl = SearchCluster()
    print(cl.search("merluza Cantabrico V05", k=5)[["kind", "score", "shard", "text"]].to_string(index=False))
    print(lag_demo())
