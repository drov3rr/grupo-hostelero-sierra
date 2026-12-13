"""Idea 6 - Distributed systems lab with the group's real sales lines (Module 04).

A. Shard key choice. Six primary shards hold the 2 million sales lines. Which key?
     venue_id | business_date | ticket_id | (venue_id, business_date)
   Measured on the real data: storage balance, the nightly write hot spot, and how many
   shards a manager's query ("my venue, yesterday") and the group report must touch.
B. Replica lag. Each revised figure is written to the primary and copied to a replica.
   Managers open the app seconds after the "figure revised" notice. With asynchronous
   replication some reads hit a replica that has not caught up yet -> they see the OLD figure.
   Compared with synchronous replication and with read-your-writes routing.
C. CAP during a network partition (used interactively by the dashboard): choose
   consistency (refuse to answer) or availability (answer, possibly stale).

Run:  python src/distributed_lab.py
"""
import json
import shutil

import duckdb
import numpy as np
import pandas as pd

import config as C

OUT = C.DATA / "distributed"
SHARDS = 6


def shard_keys(con):
    keys = {
        "venue_id": "hash(venue_id)",
        "business_date": "hash(business_date)",
        "ticket_id": "hash(ticket_id)",
        "venue_id + business_date": "hash(venue_id || CAST(business_date AS VARCHAR))",
    }
    rows, dist = [], []
    for name, expr in keys.items():
        con.execute(f"CREATE OR REPLACE TEMP TABLE s AS SELECT venue_id, business_date, ({expr}) % {SHARDS} AS shard "
                    "FROM fact_sales_line")
        per_shard = con.sql("SELECT shard, count(*) n FROM s GROUP BY 1 ORDER BY 1").df()
        night = con.execute("""SELECT avg(mx) FROM (SELECT business_date, max(n) / sum(n) AS mx
                           FROM (SELECT business_date, shard, count(*) n FROM s GROUP BY 1, 2) GROUP BY 1)""").fetchall()[0][0]
        mgr = con.execute("SELECT avg(k) FROM (SELECT venue_id, business_date, count(DISTINCT shard) k FROM s GROUP BY 1, 2)").fetchall()[0][0]
        grp = con.execute("SELECT avg(k) FROM (SELECT business_date, count(DISTINCT shard) k FROM s GROUP BY 1)").fetchall()[0][0]
        rows.append(dict(shard_key=name, storage_max_over_avg=round(per_shard.n.max() / per_shard.n.mean(), 2),
                         nightly_writes_on_busiest_shard_pct=round(100 * night, 1),
                         shards_per_manager_query=round(mgr, 2), shards_per_group_report=round(grp, 2)))
        dist += [dict(shard_key=name, shard=f"S{int(r.shard) + 1}", lines=int(r.n)) for r in per_shard.itertuples()]
    return pd.DataFrame(rows), pd.DataFrame(dist)


def replica_lag(con, reads_per_revision=20, seed=3):
    rev = con.sql("""SELECT venue_id, business_date, official_received_at AS written_at, revision_pct
                     FROM report_log WHERE revised_after_report""").df()
    rng = np.random.default_rng(seed)
    hour = rev.written_at.dt.hour.values
    peak = (hour >= 0) & (hour < 5)                                    # nightly ingestion load
    lag = np.where(peak, rng.lognormal(np.log(3.0), 1.0, len(rev)), rng.lognormal(np.log(0.4), 0.8, len(rev)))
    tail = rng.random(len(rev)) < 0.05
    lag[tail] += rng.uniform(20, 90, tail.sum())                       # replica busy rebuilding an index
    rows = []
    for i in range(len(rev)):
        notify = rng.uniform(2, 20, reads_per_revision)                # manager taps the notification
        to_replica = rng.random(reads_per_revision) < 0.5              # load balancer: half the reads to the replica
        rows.append(dict(stale_async=int(((notify < lag[i]) & to_replica).sum()), reads=reads_per_revision))
    r = pd.DataFrame(rows)
    stale = r.stale_async.sum() / r.reads.sum()
    lag_df = pd.DataFrame(dict(written_at=rev.written_at, lag_seconds=lag, nightly_peak=peak))
    summary = pd.DataFrame([
        dict(strategy="Asynchronous replication, reads to any copy", stale_reads_pct=round(100 * stale, 1),
             write_latency_p50_s=0.01, write_latency_p95_s=0.02,
             note="fast writes; some managers see the old figure after the notice"),
        dict(strategy="Synchronous replication (wait for replica)", stale_reads_pct=0.0,
             write_latency_p50_s=round(float(np.median(lag)), 2), write_latency_p95_s=round(float(np.quantile(lag, .95)), 2),
             note="never stale; every write waits for the slowest copy"),
        dict(strategy="Async + read-your-writes after a notice", stale_reads_pct=0.0,
             write_latency_p50_s=0.01, write_latency_p95_s=0.02,
             note="reads that follow a notice go to the primary until the replica confirms"),
    ])
    return summary, lag_df


class Cluster:
    """Three nodes. Shard 'venue figures' has its primary on N1 and replicas on N2, N3.
    A correction was written to N1 and reached N2, but N3 still holds the 07:00 figure."""

    def __init__(self, at_report, corrected):
        self.values = {"N1": corrected, "N2": corrected, "N3": at_report}
        self.primary = "N1"

    def read(self, client_node, partitioned, mode):
        reachable = {"N1", "N2", "N3"} if not partitioned else ({"N3"} if client_node == "N3" else {"N1", "N2"})
        if self.primary in reachable or "N2" in reachable:
            node = self.primary if self.primary in reachable else "N2"
            return dict(answer=self.values[node], served_by=node, stale=False, error=None)
        if mode == "CP":   # consistency first: no quorum, no answer
            return dict(answer=None, served_by=None, stale=None,
                        error="Unavailable: cannot confirm the latest figure during the partition")
        node = sorted(reachable)[0]  # availability first: answer from what we have
        return dict(answer=self.values[node], served_by=node, stale=self.values[node] != self.values[self.primary],
                    error=None)


def main():
    if OUT.exists():
        shutil.rmtree(OUT)
    OUT.mkdir(parents=True)
    con = duckdb.connect(str(C.WAREHOUSE), read_only=True)
    keys, dist = shard_keys(con)
    keys.to_parquet(OUT / "shard_keys.parquet"); dist.to_parquet(OUT / "shard_distribution.parquet")
    print(keys.to_string(index=False))
    summ, lag = replica_lag(con)
    summ.to_parquet(OUT / "replica_strategies.parquet"); lag.to_parquet(OUT / "replica_lag.parquet")
    print(summ.to_string(index=False))
    ex = con.sql("""SELECT venue_id, business_date, net_sales_at_report, official_net_sales FROM report_log
                    WHERE revision_type = 'correction' ORDER BY abs(revision_pct) DESC LIMIT 1""").df().iloc[0]
    (OUT / "cap_example.json").write_text(json.dumps(dict(venue_id=ex.venue_id, business_date=str(ex.business_date),
                                                          at_report=float(ex.net_sales_at_report),
                                                          corrected=float(ex.official_net_sales)), indent=2))
    c = Cluster(ex.net_sales_at_report, ex.official_net_sales)
    for mode in ("CP", "AP"):
        print(mode, c.read("N3", True, mode))


if __name__ == "__main__":
    main()
