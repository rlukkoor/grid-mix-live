"""Power flows between grids and consumption based carbon intensity.

Shared by build_parquet.py (the full history) and recent.py (the newest hours).

pair_flows    turns EIA-930 interchange (each BA's metered flow with each neighbor, positive
              meaning it sends power out) into one net flow per pair and hour. When both sides
              report, the two are averaged; when only one does, that one is used.

trace         works out what each grid's consumed power emits. Every grid's consumption mixes its
              own generation with its imports, and each import carries the consumed intensity of
              the grid it came from. For grid i in a given hour:

                  c_i * (G_i + sum_j M_ji) = G_i * p_i + sum_j M_ji * c_j

              where G is generation, p is production intensity, and M_ji is power flowing from
              j to i. That is one small linear system per hour. Grids that trade power but report
              no generation that hour (Canadian and Mexican grids, or a BA with a gap) are given
              the US48 production intensity for that hour, which is how EIA treats imports.
"""
import numpy as np
import pandas as pd

# EIA-930 regional totals: never nodes in the flow network
REGIONS = {"US48", "CAL", "CAR", "CENT", "FLA", "MIDA", "MIDW", "NE", "NY", "NW",
           "SE", "SW", "TEN", "TEX"}


def pair_flows(ix):
    """ix: columns ts, fromba, toba, mwh. Returns ts, from_ba, to_ba, mwh (> 0), one row per pair and hour."""
    d = ix.dropna(subset=["mwh"])
    d = d[~d["fromba"].isin(REGIONS) & ~d["toba"].isin(REGIONS) & (d["fromba"] != d["toba"])]
    if d.empty:
        return pd.DataFrame(columns=["ts", "from_ba", "to_ba", "mwh"])
    a = np.where(d["fromba"] < d["toba"], d["fromba"], d["toba"])
    b = np.where(d["fromba"] < d["toba"], d["toba"], d["fromba"])
    v = np.where(d["fromba"] < d["toba"], d["mwh"], -d["mwh"])     # flow from a to b
    p = pd.DataFrame({"ts": d["ts"].values, "a": a, "b": b, "v": v})
    p = p.groupby(["ts", "a", "b"], as_index=False, sort=False)["v"].mean()
    p = p[p["v"] != 0]
    out = pd.DataFrame({
        "ts": p["ts"].values,
        "from_ba": np.where(p["v"] > 0, p["a"], p["b"]),
        "to_ba": np.where(p["v"] > 0, p["b"], p["a"]),
        "mwh": np.abs(p["v"].values),
    })
    return out.sort_values(["ts", "from_ba", "to_ba"], kind="stable").reset_index(drop=True)


def trace(hourly, flows, fallback):
    """
    hourly    columns respondent, ts, gen_mwh, intensity (production, g/kWh); BAs only
    flows     output of pair_flows
    fallback  Series of g/kWh indexed by ts (US48 production intensity) for grids with no data
    Returns   respondent, ts, consumed_g_per_kwh, import_mwh, export_mwh
    """
    h = hourly[~hourly["respondent"].isin(REGIONS)]
    codes = sorted(set(h["respondent"]) | set(flows["from_ba"]) | set(flows["to_ba"]))
    if not codes:
        return pd.DataFrame(columns=["respondent", "ts", "consumed_g_per_kwh", "import_mwh", "export_mwh"])
    idx = {c: i for i, c in enumerate(codes)}
    ts_all = np.array(sorted(set(h["ts"]) | set(flows["ts"])))
    T, N = len(ts_all), len(codes)
    tpos = pd.Series(np.arange(T), index=ts_all)

    G = np.zeros((T, N))
    P = np.full((T, N), np.nan)
    ti, ri = tpos[h["ts"].values].values, h["respondent"].map(idx).values
    G[ti, ri] = np.nan_to_num(h["gen_mwh"].values.astype(float))
    P[ti, ri] = h["intensity"].values.astype(float)
    G[~np.isfinite(P)] = 0          # no intensity means we can't use that generation

    fb = pd.Series(fallback).reindex(ts_all).values.astype(float)
    row_mean = np.nanmean(np.where(G > 0, P, np.nan), axis=1) if N else np.full(T, np.nan)
    fb = np.where(np.isfinite(fb), fb, row_mean)

    f = flows.sort_values("ts", kind="stable")
    fti = tpos[f["ts"].values].values
    fa, fb_i, fv = f["from_ba"].map(idx).values, f["to_ba"].map(idx).values, f["mwh"].values.astype(float)
    bounds = np.searchsorted(fti, np.arange(T + 1))

    C = np.full((T, N), np.nan)
    IMP = np.zeros((T, N))
    EXP = np.zeros((T, N))
    for t in range(T):
        s, e = bounds[t], bounds[t + 1]
        g = G[t]
        M = np.zeros((N, N))                       # M[j, i] = power from j to i
        np.add.at(M, (fa[s:e], fb_i[s:e]), fv[s:e])
        imp, exp = M.sum(0), M.sum(1)
        IMP[t], EXP[t] = imp, exp
        K = np.flatnonzero(g > 0)
        if not len(K):
            continue
        F = np.flatnonzero(g <= 0)
        cf = fb[t] if np.isfinite(fb[t]) else 0.0
        A = np.diag(g[K] + imp[K]) - M[np.ix_(K, K)].T
        b = g[K] * P[t, K] + M[np.ix_(F, K)].sum(0) * cf
        try:
            C[t, K] = np.linalg.solve(A, b)
        except np.linalg.LinAlgError:
            continue

    tt, nn = np.nonzero(np.isfinite(C) | (IMP > 0) | (EXP > 0))
    out = pd.DataFrame({
        "respondent": np.array(codes)[nn],
        "ts": ts_all[tt],
        "consumed_g_per_kwh": C[tt, nn],
        "import_mwh": IMP[tt, nn],
        "export_mwh": EXP[tt, nn],
    })
    # keep rows for grids we actually report on (not Canadian or Mexican neighbors)
    return out[out["respondent"].isin(set(h["respondent"]))].reset_index(drop=True)
