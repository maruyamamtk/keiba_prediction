"""Issue #550: 直近グリッドで「近傍の中央値」が両期間とも高く、購入数の多い点を探し、約2年のグリッドでも確かめる。

近傍は 期待値の閾値 ±1段 × 確率の下限 ±1段 × 候補頭数 ±1（自分を含む最大27点）。
出力: ~/.cache/keiba_prediction/issue550/robust_points.csv
"""

from pathlib import Path

import numpy as np
import pandas as pd

OUT = Path.home() / ".cache/keiba_prediction/issue550"
ERS = [1.2, 1.3, 1.4, 1.5, 1.6, 1.7, 1.8, 1.8826, 1.9, 2.0, 2.1, 2.2]
MPS = [0.16, 0.19, 0.22, 0.2472, 0.28, 0.31, 0.34, 0.37]
TNS = [3, 4, 5, 6]


def neighbor_median(w: pd.DataFrame, col: str) -> pd.Series:
    g = w.set_index(["er", "mp", "top_n"])[col]
    out = {}
    for (er, mp, tn) in g.index:
        i, j = ERS.index(er), MPS.index(mp)
        keys = [(ERS[a], MPS[b], t) for a in range(max(0, i - 1), min(len(ERS), i + 2))
                for b in range(max(0, j - 1), min(len(MPS), j + 2)) for t in (tn - 1, tn, tn + 1)]
        out[(er, mp, tn)] = float(np.median([g[k] for k in keys if k in g.index]))
    return pd.Series(out)


def main() -> None:
    pd.set_option("display.width", 250)
    w = pd.read_csv(OUT / "pareto_recent.csv")
    rows = []
    for v, x in w.groupby("variant"):
        x = x.copy()
        idx = list(zip(x.er, x.mp, x.top_n))
        for col in ("roi_search", "roi_holdout", "perday_holdout"):
            x[f"nb_{col}"] = neighbor_median(x, col).reindex(idx).to_numpy()
        rows.append(x)
    t = pd.concat(rows)
    long = pd.read_csv(OUT / "pareto_long.csv")
    t = t.merge(long[["er", "mp", "top_n", "roi", "perday", "lcb"]].rename(
        columns={"roi": "roi_2y", "perday": "perday_2y", "lcb": "lcb_2y"}), on=["er", "mp", "top_n"], how="left")
    t.to_csv(OUT / "robust_points.csv", index=False)
    c = ["variant", "er", "mp", "top_n", "roi_search", "roi_holdout", "nb_roi_search", "nb_roi_holdout",
         "perday_holdout", "lcb_holdout", "roi_2y", "perday_2y"]
    for v in ("p0927", "p1207", "p_ens", "p_min"):
        x = t[(t.variant == v) & (t.nb_roi_search >= 100) & (t.nb_roi_holdout >= 100)].sort_values("perday_holdout", ascending=False)
        print(f"{v}: 近傍の中央値が両期間とも100%以上 {len(x)}点（上位、ホールドアウトの1日あたり購入数順）")
        print(x[c].head(8).round(3).to_string(index=False))


if __name__ == "__main__":
    main()
