"""市場の見立て（市場確率）とモデル確率を比べ、市場が過小評価している馬を判定する（Issue #514）。

市場確率の定義:
  - market_win_prob        : 単勝オッズの逆数を正規化した勝率（控除率を除く）
  - market_place_prob      : 上の勝率から Harville で出した複勝率（3着以内確率）
  - place_odds_market_prob : 複勝オッズ（下限）の逆数を、払戻の対象頭数（8頭以上=3・それ未満=2）に正規化した値
  - PopularityRates        : 頭数帯 × 人気順ごとの、過去の実際の勝率・複勝率（評価期間より前のデータで作る）

過小評価の判定:
  - ratio : model / market
  - diff  : model − market
  - logit : logit(model) − logit(market)

人気帯と過小評価の判定を掛け合わせた A〜F の分類（#516・#517・#518 で共用）:
  | 人気帯        | 過小評価 | それ以外 |
  | 1〜3番人気    | A        | B        |
  | 4〜6番人気    | C        | D        |
  | 7番人気以下   | E        | F        |
"""

import numpy as np
import pandas as pd

from src.backtest.combo_probability import harville_place_probs

_EPS = 1e-6

# 人気帯の境界（人気順）。(上限の人気順, 帯の名前)
POPULARITY_BANDS: tuple[tuple[int, str], ...] = ((3, "pop"), (6, "mid"), (99, "long"))
# 人気帯 × 過小評価 → 分類
_ROLE = {("pop", True): "A", ("pop", False): "B", ("mid", True): "C", ("mid", False): "D",
         ("long", True): "E", ("long", False): "F"}
# 頭数帯の境界（出走頭数）。PopularityRates の集計単位
FIELD_BANDS: tuple[tuple[int, str], ...] = ((9, "s"), (13, "m"), (99, "l"))


def market_win_prob(win_odds: np.ndarray) -> np.ndarray:
    """単勝オッズから市場の勝率を出す。逆数を合計1に正規化して控除率を除く。

    オッズが欠けている・0以下の馬がいるレースは、すべて NaN を返す（一部だけ正規化すると歪むため）。
    """
    o = np.asarray(win_odds, dtype=float)
    if len(o) == 0 or not np.all(o > 0):
        return np.full(len(o), np.nan)
    inv = 1.0 / o
    return inv / inv.sum()


def market_place_prob(win_odds: np.ndarray) -> np.ndarray:
    """市場の勝率から Harville で出した複勝率（3着以内確率）"""
    q = market_win_prob(win_odds)
    if np.isnan(q).any() or len(q) < 3:
        return np.full(len(q), np.nan)
    return harville_place_probs(q)


def place_slots(n_runners: int) -> int:
    """複勝の払戻対象の頭数（JRA: 8頭以上は3着まで、5〜7頭は2着まで）"""
    return 3 if n_runners >= 8 else 2


def place_odds_market_prob(place_odds: np.ndarray) -> np.ndarray:
    """複勝オッズ（下限）の逆数を、払戻対象の頭数の合計に正規化した市場の複勝率"""
    o = np.asarray(place_odds, dtype=float)
    if len(o) == 0 or not np.all(o > 0):
        return np.full(len(o), np.nan)
    inv = 1.0 / o
    return np.clip(inv / inv.sum() * place_slots(len(o)), None, 0.99)


def popularity_rank(win_odds: np.ndarray) -> np.ndarray:
    """単勝オッズの低い順の人気順（同じオッズは同じ順位・小さい方）"""
    return pd.Series(np.asarray(win_odds, dtype=float)).rank(method="min").to_numpy().astype(int)


def popularity_band(rank: np.ndarray | int) -> np.ndarray:
    """人気順 → 人気帯（pop / mid / long）"""
    r = np.atleast_1d(np.asarray(rank, dtype=int))
    out = np.full(len(r), POPULARITY_BANDS[-1][1], dtype=object)
    for upper, name in reversed(POPULARITY_BANDS):
        out[r <= upper] = name
    return out


def field_band(n_runners: int) -> str:
    for upper, name in FIELD_BANDS:
        if n_runners <= upper:
            return name
    return FIELD_BANDS[-1][1]


class PopularityRates:
    """頭数帯 × 人気順ごとの、過去の実際の勝率・複勝率

    評価期間より前の結果だけで作ること（as-of）。人気順 max_rank より後ろはまとめて1つの値にする。
    """

    def __init__(self, table: pd.DataFrame, max_rank: int = 12):
        self.table = table
        self.max_rank = max_rank
        self._map = {(r.field_band, int(r.rank)): (float(r.win_rate), float(r.place_rate))
                     for r in table.itertuples()}

    @classmethod
    def fit(cls, results: pd.DataFrame, max_rank: int = 12) -> "PopularityRates":
        """results: race_id, win_popularity, finish_position（取消・除外は除いておく）"""
        df = results[["race_id", "win_popularity", "finish_position"]].dropna().copy()
        n = df.groupby("race_id")["race_id"].transform("size")
        df["field_band"] = [field_band(int(v)) for v in n]
        df["rank"] = np.minimum(df["win_popularity"].astype(int), max_rank)
        df["win"] = (df["finish_position"] == 1).astype(float)
        df["place"] = (df["finish_position"] <= 3).astype(float)
        t = df.groupby(["field_band", "rank"]).agg(n=("win", "size"), win_rate=("win", "mean"),
                                                   place_rate=("place", "mean")).reset_index()
        return cls(t, max_rank)

    def lookup(self, ranks: np.ndarray, n_runners: int) -> tuple[np.ndarray, np.ndarray]:
        """(勝率, 複勝率) をレースの人気順の並びで返す"""
        fb = field_band(n_runners)
        vals = [self._map.get((fb, min(int(r), self.max_rank)), (np.nan, np.nan)) for r in ranks]
        a = np.array(vals, dtype=float).reshape(-1, 2)
        return a[:, 0], a[:, 1]


def undervalue_score(model: np.ndarray, market: np.ndarray, kind: str) -> np.ndarray:
    """モデル確率が市場確率をどれだけ上回るか。kind: ratio / diff / logit"""
    m = np.clip(np.asarray(model, dtype=float), _EPS, 1 - _EPS)
    k = np.clip(np.asarray(market, dtype=float), _EPS, 1 - _EPS)
    if kind == "ratio":
        return m / k
    if kind == "diff":
        return m - k
    if kind == "logit":
        return np.log(m / (1 - m)) - np.log(k / (1 - k))
    raise ValueError(f"unknown kind: {kind}")


def classify_roles(pop_rank: np.ndarray, undervalued: np.ndarray) -> np.ndarray:
    """人気順と過小評価フラグから A〜F の分類を付ける"""
    bands = popularity_band(pop_rank)
    uv = np.asarray(undervalued, dtype=bool)
    return np.array([_ROLE[(b, bool(u))] for b, u in zip(bands, uv)], dtype=object)
