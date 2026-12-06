"""戦略の数値の選び方について、過剰適合の確率を測る（Issue #533）。

組み合わせ対称交差検証（Bailey ら）: 期間を時系列順に S 個の区切りに分け、そのうち S/2 個（選ぶ側）で
最良の点を選び、残り S/2 個（確かめる側）での順位（全候補の中の相対順位）を見る。全ての分け方
C(S, S/2) 通りについて、選んだ点が確かめる側で中央値を下回る割合を「過剰適合の確率」とする。
50% に近いほど、選び方は偶然に頼っている（選ばずに無作為に選んだのと変わらない）。

walk_forward.py grid の出力（race_grid.parquet）を使う。

usage:
  .venv/bin/python scripts/pbo.py <race_grid.parquet> [<race_grid.parquet> ...] [--blocks 8] [--min-bets 150]
"""

import argparse
import sys
from itertools import combinations
from pathlib import Path

import numpy as np
import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))

from walk_forward import ERS, MPS, PROD  # noqa: E402

REDUCED = [(er, mp, 4) for er in (1.5, 1.8, 2.1) for mp in (0.22, 0.26, 0.30)]  # 事前に決めた少数の候補


def block_matrix(d: pd.DataFrame, blocks: int) -> tuple[list[tuple], np.ndarray, np.ndarray, np.ndarray]:
    """点 × 区切り の賭け金・払戻・賭け数の行列"""
    d = d[~(np.isclose(d["er"], PROD[0]) & np.isclose(d["mp"], PROD[1]))].copy()
    races = d[["race_id", "race_date"]].drop_duplicates("race_id").sort_values(["race_date", "race_id"])
    races["block"] = np.arange(len(races)) * blocks // len(races)
    d = d.merge(races[["race_id", "block"]], on="race_id")
    pts = sorted(d[["er", "mp", "top_n"]].drop_duplicates().itertuples(index=False, name=None))
    idx = {p: i for i, p in enumerate(pts)}
    S = np.zeros((len(pts), blocks))
    R = np.zeros_like(S)
    B = np.zeros_like(S)
    g = d.groupby(["er", "mp", "top_n", "block"]).agg(s=("stake", "sum"), r=("ret", "sum"), b=("bets", "sum"))
    for (er, mp, tn, bl), row in g.iterrows():
        i = idx[(er, mp, tn)]
        S[i, bl], R[i, bl], B[i, bl] = row["s"], row["r"], row["b"]
    return pts, S, R, B


def neighbor_median(pts: list[tuple], roi: np.ndarray) -> np.ndarray:
    pos = {p: i for i, p in enumerate(pts)}
    out = np.full(len(pts), np.nan)
    for i, (er, mp, tn) in enumerate(pts):
        a, b = ERS.index(er), MPS.index(mp)
        nb = [pos[k] for k in ((ERS[x], MPS[y], t) for x in range(max(0, a - 1), min(len(ERS), a + 2))
                                for y in range(max(0, b - 1), min(len(MPS), b + 2)) for t in (tn - 1, tn, tn + 1))
              if k in pos]
        out[i] = np.nanmedian(roi[nb])
    return out


def pbo(pts, S, R, B, method: str, subset: list[tuple] | None, min_bets: int) -> dict:
    n_blocks = S.shape[1]
    keep = np.array([subset is None or p in subset for p in pts])
    lambdas, oos_best, oos_med = [], [], []
    for ins in combinations(range(n_blocks), n_blocks // 2):
        oos = [k for k in range(n_blocks) if k not in ins]
        with np.errstate(all="ignore"):
            roi_is = R[:, ins].sum(1) / S[:, ins].sum(1) * 100
            roi_oos = R[:, oos].sum(1) / S[:, oos].sum(1) * 100
        ok = keep & (B[:, ins].sum(1) >= min_bets) & np.isfinite(roi_is) & np.isfinite(roi_oos)
        if ok.sum() < 3:
            continue
        crit = neighbor_median(pts, np.where(keep, roi_is, np.nan)) if method == "robust" else roi_is
        crit = np.where(ok, crit, -np.inf)
        best = int(np.argmax(crit))
        cand = roi_oos[ok]
        rank = (cand < roi_oos[best]).sum() + 0.5 * ((cand == roi_oos[best]).sum() - 1)
        w = (rank + 0.5) / (len(cand) + 1)  # 相対順位（0〜1）
        lambdas.append(np.log(w / (1 - w)))
        oos_best.append(roi_oos[best])
        oos_med.append(np.median(cand))
    lam = np.array(lambdas)
    return {"splits": len(lam), "pbo": float((lam <= 0).mean()), "oos_best_mean": float(np.mean(oos_best)),
            "oos_median_mean": float(np.mean(oos_med)), "logit_mean": float(lam.mean())}


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("grids", nargs="+")
    ap.add_argument("--blocks", type=int, default=8)
    ap.add_argument("--min-bets", type=int, default=150)
    a = ap.parse_args()
    rows = []
    for path in a.grids:
        d = pd.read_parquet(path)
        pts, S, R, B = block_matrix(d, a.blocks)
        for method, subset, label in (("max1", None, "最大の1点・280点"), ("robust", None, "近傍の中央値・280点"),
                                      ("max1", REDUCED, "最大の1点・9点")):
            rows.append({"data": Path(path).parent.name, "method": label,
                         **pbo(pts, S, R, B, method, subset, a.min_bets)})
            print(rows[-1], flush=True)
    pd.DataFrame(rows).to_csv(Path(a.grids[0]).parent.parent / "pbo.csv", index=False)


if __name__ == "__main__":
    main()
