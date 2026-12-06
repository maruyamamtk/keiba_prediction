"""買い方（単点・ボックス・流し・フォーメーション）から買い目を作り、的中確率を出す（Issue #515）。

買い目は馬番のタプル（昇順）で表す。単勝・複勝は1頭、ワイド・馬連は2頭、三連複は3頭。

的中確率は Harville モデルの着順の分布（1着 a・2着 b・3着 c の確率 P(a,b,c)）から出す。
買い目全体の的中確率は、点ごとの確率を足さずに「どれか1点でも当たる着順」の確率の和として出す
（ボックスやワイドでは、1つの着順で複数の点が同時に当たるため）。

複勝は8頭以上で3着まで、7頭以下で2着まで払戻があるが、ここでは常に3着までとして近似する
（精算は払戻データで行うので、精算には影響しない）。
"""

from itertools import combinations, product

import numpy as np

N_HORSES = {"win": 1, "place": 1, "wide": 2, "umaren": 2, "sanrenpuku": 3}


def _norm(t) -> tuple[int, ...]:
    return tuple(sorted(int(h) for h in t))


def box(horses: list[int], bet_type: str) -> list[tuple[int, ...]]:
    """ボックス: horses の全組み合わせ"""
    k = N_HORSES[bet_type]
    return [_norm(c) for c in combinations(horses, k)]


def nagashi(axis: list[int], partners: list[int], bet_type: str) -> list[tuple[int, ...]]:
    """流し: 軸の馬を全て含み、残りを相手から選ぶ組み合わせ

    ワイド・馬連は軸1頭、三連複は軸1頭（相手から2頭）または軸2頭（相手から1頭）。
    """
    k = N_HORSES[bet_type]
    rest = k - len(axis)
    if rest < 1:
        raise ValueError(f"{bet_type} で軸 {len(axis)} 頭の流しはできない")
    others = [h for h in partners if h not in axis]
    return sorted({_norm(list(axis) + list(c)) for c in combinations(others, rest)})


def formation(columns: list[list[int]], bet_type: str) -> list[tuple[int, ...]]:
    """フォーメーション: 列ごとに1頭ずつ選んだ組（同じ馬の重複なし・順序は問わない）"""
    k = N_HORSES[bet_type]
    if len(columns) != k:
        raise ValueError(f"{bet_type} は {k} 列が必要")
    out = set()
    for c in product(*columns):
        if len(set(c)) == k:
            out.add(_norm(c))
    return sorted(out)


def outcome_tensor(q: np.ndarray) -> np.ndarray:
    """Harville の P(a が1着, b が2着, c が3着) を n×n×n で返す（q は1着確率・合計1）"""
    w = np.clip(np.asarray(q, dtype=float), 1e-12, None)
    w = w / w.sum()
    n = len(w)
    p12 = w[:, None] * w[None, :] / np.clip(1.0 - w, 1e-12, None)[:, None]
    np.fill_diagonal(p12, 0.0)
    rem2 = np.clip(1.0 - w[:, None] - w[None, :], 1e-12, None)
    p123 = p12[:, :, None] * w[None, None, :] / rem2[:, :, None]
    idx = np.arange(n)
    p123 *= (idx[None, None, :] != idx[:, None, None]) & (idx[None, None, :] != idx[None, :, None])
    return p123


def hit_mask(tickets: list[tuple[int, ...]], bet_type: str, horse_numbers: list[int]) -> np.ndarray:
    """着順 (a,b,c)（horse_numbers の位置）ごとに、どれか1点が当たるかを n×n×n の bool で返す"""
    pos = {int(h): i for i, h in enumerate(horse_numbers)}
    n = len(horse_numbers)
    a = np.arange(n)[:, None, None]
    b = np.arange(n)[None, :, None]
    c = np.arange(n)[None, None, :]
    mask = np.zeros((n, n, n), dtype=bool)
    if not tickets:
        return mask
    if bet_type in ("win", "place"):
        v = np.zeros(n, dtype=bool)
        for t in tickets:
            v[pos[t[0]]] = True
        if bet_type == "win":
            return np.broadcast_to(v[:, None, None], (n, n, n)).copy()
        return v[a] | v[b] | v[c]
    if bet_type in ("wide", "umaren"):
        m = np.zeros((n, n), dtype=bool)
        for t in tickets:
            i, j = pos[t[0]], pos[t[1]]
            m[i, j] = m[j, i] = True
        if bet_type == "umaren":
            return np.broadcast_to(m[:, :, None], (n, n, n)).copy()
        return m[a, b] | m[a, c] | m[b, c]
    if bet_type == "sanrenpuku":
        m = np.zeros((n, n, n), dtype=bool)
        for t in tickets:
            i, j, k = (pos[h] for h in t)
            for x, y, z in ((i, j, k), (i, k, j), (j, i, k), (j, k, i), (k, i, j), (k, j, i)):
                m[x, y, z] = True
        return m
    raise ValueError(bet_type)


def ticket_probs(tickets: list[tuple[int, ...]], bet_type: str, horse_numbers: list[int],
                 p123: np.ndarray) -> np.ndarray:
    """点ごとの的中確率"""
    return np.array([float(p123[hit_mask([t], bet_type, horse_numbers)].sum()) for t in tickets])


def union_hit_prob(tickets: list[tuple[int, ...]], bet_type: str, horse_numbers: list[int],
                   p123: np.ndarray) -> float:
    """買い目全体（どれか1点でも当たる）の的中確率"""
    return float(p123[hit_mask(tickets, bet_type, horse_numbers)].sum())


def prob_tables(q: np.ndarray) -> dict[str, np.ndarray]:
    """点ごとの的中確率の表（位置で引く）: win/place は長さ n、wide/umaren は n×n、sanrenpuku は n×n×n"""
    p123 = outcome_tensor(q)
    s = (p123 + p123.transpose(0, 2, 1) + p123.transpose(1, 0, 2) + p123.transpose(1, 2, 0)
         + p123.transpose(2, 0, 1) + p123.transpose(2, 1, 0))
    p12 = p123.sum(axis=2)
    wide = s.sum(axis=2)
    np.fill_diagonal(wide, 0.0)
    return {"p123": p123, "win": p123.sum(axis=(1, 2)),
            "place": p123.sum(axis=(1, 2)) + p123.sum(axis=(0, 2)) + p123.sum(axis=(0, 1)),
            "wide": wide, "umaren": p12 + p12.T, "sanrenpuku": s}


def lookup_prob(tables: dict[str, np.ndarray], ticket: tuple[int, ...], bet_type: str,
                pos: dict[int, int]) -> float:
    idx = tuple(pos[h] for h in ticket)
    return float(tables[bet_type][idx])
