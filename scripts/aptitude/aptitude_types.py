"""9軸の高低とレース展開タイプの判定（Issue #474〜#476）。

クラスタリングの代わりに、解釈しやすい2つの区分を使う。
- 軸ごとの高低: 低（-1）/ 中間（0）/ 高（+1）。中間は |値| < neutral
- レース展開タイプ: 上がり・ラップの形・全体時計の高低の組み合わせで8タイプ。
  中間の軸が1つなら「2タイプの境目」（mid1）、2つ以上なら「はっきりしない」（unclear）

neutral（中間の閾値）は、軸ごとに渡せる（float なら全軸共通、dict なら {軸: 閾値}）。
  - 馬: 「同じ馬の中での出来のばらつき（標準偏差）の 3%」（全軸共通）
  - 父馬・母父馬: 「そのカテゴリの父馬どうしの値のばらつき（標準偏差）の 0.25 倍」（軸ごと）。
    父馬の値は多くの産駒の平均で幅が小さく、馬と同じ閾値ではほとんどが中間になるため
レポートの表で「—」と表示するのは、高低が中間（0）の軸。
"""

from __future__ import annotations

from collections.abc import Mapping

import numpy as np
import pandas as pd

# a: 上がり（-1 速い / +1 かかる）、l: ラップの形（-1 後傾 / +1 前傾）、t: 全体時計（-1 速い / +1 かかる）
RACE_TYPES = [
    {"id": 1, "a": -1, "l": -1, "t": -1, "name": "高速馬場の瞬発力勝負", "desc": "速い馬場で道中は落ち着き、最後は切れ味比べ"},
    {"id": 2, "a": -1, "l": -1, "t": 1, "name": "超スローの上がり勝負", "desc": "前半が極端に遅く、全体時計は遅いのに上がりだけ速い"},
    {"id": 3, "a": -1, "l": 1, "t": -1, "name": "高速持続", "desc": "前半から速く、最後も落ちない"},
    {"id": 4, "a": -1, "l": 1, "t": 1, "name": "中盤が緩む流れ", "desc": "前半は速いが中盤で緩み、最後は速い（めったにない形）"},
    {"id": 5, "a": 1, "l": 1, "t": -1, "name": "速い馬場のハイペース消耗戦", "desc": "前半から飛ばし最後は脚が上がるが、全体時計は速い"},
    {"id": 6, "a": 1, "l": 1, "t": 1, "name": "タフな消耗戦", "desc": "道悪や力の要る馬場でのハイペース"},
    {"id": 7, "a": 1, "l": -1, "t": 1, "name": "重い馬場の力比べ", "desc": "道中は遅く、最後も時計がかかる"},
    {"id": 8, "a": 1, "l": -1, "t": -1, "name": "ロングスパート戦", "desc": "前半は遅いが中盤から速くなり、上がりがかかる（めったにない形）"},
]
TYPE_AXES = [("x_agari", "a", "上がり"), ("x_lap", "l", "ラップ"), ("x_time", "t", "時計")]
TYPE_KEYS = [str(t["id"]) for t in RACE_TYPES] + ["mid1", "unclear"]
TYPE_LABELS = {str(t["id"]): f"{t['id']} {t['name']}" for t in RACE_TYPES} | {"mid1": "2タイプの境目", "unclear": "はっきりしない"}


def level(value: float, neutral: float) -> int:
    """軸の高低: -1（低）/ 0（中間）/ +1（高）。欠損は中間とする。"""
    if value is None or not np.isfinite(value) or abs(value) < neutral:
        return 0
    return 1 if value > 0 else -1


def _neutral_for(neutral: float | Mapping[str, float], axis: str) -> float:
    return float(neutral[axis]) if isinstance(neutral, Mapping) else float(neutral)


def race_type(agari: float, lap: float, time: float, neutral: float | Mapping[str, float]) -> dict:
    """上がり・ラップの形・全体時計の値からレース展開タイプを判定する。

    Returns:
        {"key": "1"〜"8" / "mid1" / "unclear", "cands": [当てはまりうるタイプ番号], "mids": [中間の軸名]}
    """
    signs = {k: level(v, _neutral_for(neutral, ax)) for (ax, k, _), v in zip(TYPE_AXES, (agari, lap, time))}
    cands = [t["id"] for t in RACE_TYPES if all(signs[k] == 0 or t[k] == signs[k] for _, k, _ in TYPE_AXES)]
    mids = [name for _, k, name in TYPE_AXES if signs[k] == 0]
    key = str(cands[0]) if len(cands) == 1 else "mid1" if len(cands) == 2 else "unclear"
    return {"key": key, "cands": cands, "mids": mids}


def add_levels_and_type(df: pd.DataFrame, axes: list[str], neutral: float | Mapping[str, float]) -> pd.DataFrame:
    """各軸の高低（{軸}_level）と展開タイプ（type_key / type_cands / type_mids）の列を加える。"""
    out = df.copy()
    for a in axes:
        out[f"{a}_level"] = [level(v, _neutral_for(neutral, a)) for v in out[a]]
    types = [race_type(r.x_agari, r.x_lap, r.x_time, neutral) for r in out[["x_agari", "x_lap", "x_time"]].itertuples()]
    out["type_key"] = [t["key"] for t in types]
    out["type_cands"] = [t["cands"] for t in types]
    out["type_mids"] = [t["mids"] for t in types]
    return out


def distribution_by_type(df: pd.DataFrame, axes: list[str]) -> dict[str, list[dict]]:
    """軸ごと・展開タイプごとの値の分布（10/25/50/75/90 パーセンタイルと平均）。"""
    out = {}
    for a in axes:
        rows = []
        for key in TYPE_KEYS:
            v = df.loc[df["type_key"] == key, a].to_numpy()
            if len(v) == 0:
                rows.append({"type": key, "n": 0})
                continue
            q = np.percentile(v, [10, 25, 50, 75, 90])
            rows.append({"type": key, "n": int(len(v)), "mean": round(float(v.mean()), 3),
                         **{f"p{p}": round(float(x), 3) for p, x in zip((10, 25, 50, 75, 90), q)}})
        out[a] = rows
    return out


def pedigree_neutral(base: pd.DataFrame, axes: list[str], k: float = 0.25) -> dict[str, float]:
    """父馬・母父馬用の中間の閾値: 対象の個体どうしの値のばらつき（標準偏差）の k 倍（軸ごと）。"""
    return {a: round(float(base[a].std() * k), 3) for a in axes}


def level_dict(row: Mapping, axes: list[str]) -> dict[str, int]:
    """JSON 用: {軸: 高低}。"""
    return {a: int(row[f"{a}_level"]) for a in axes}


def type_definitions() -> list[dict]:
    """レポート用のタイプ定義（JSON にそのまま入れる）。"""
    return RACE_TYPES
