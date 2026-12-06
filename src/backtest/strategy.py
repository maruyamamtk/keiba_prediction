"""
投資戦略モジュール

全レースを統一ロジックで処理し、複勝＋ワイド＋三連複＋馬連（ワイドと同組み合わせ）を選定する。
"""

import logging
from itertools import combinations

import numpy as np
import pandas as pd

from .combo_probability import (
    _invert_win_probabilities_cached,
    pair_joint_probability,
    triple_joint_probability,
)

logger = logging.getLogger(__name__)

# 人気と過小評価の分類を今の買い方に足すオプション（Issue #518）。None なら今の買い目と完全に一致する。
#   uv_threshold    : 過小評価の判定。logit(モデル複勝率) − logit(複勝オッズ由来の市場複勝率) ≥ この値（#514 の主の定義）
#   place_require_uv: ① 複勝は過小評価の馬だけ買う
#   combo_require_uv: ① ワイド・馬連・三連複の組に過小評価の馬を "any"（1頭以上）/ "all"（全頭）含むものだけ買う
#   er_mult_uv / er_mult_non_uv: ② 過小評価の馬を含む組（複勝はその馬）と、含まない組で期待値の閾値に掛ける係数
#   prioritize_uv   : ③ ワイド・馬連・三連複の候補（top_n）を、過小評価の馬を優先して選ぶ
#   race_filter     : ⑤ "need_A"（1〜3番人気に過小評価の馬がいるレースだけ）/ "skip_all_B"（1〜3番人気が全員
#                     過小評価でないレースは見送る。need_A と同じ）/ "need_A_or_E"（人気馬か7番人気以下に過小評価の馬）
DEFAULT_ROLE_OPTIONS: dict = {
    "uv_threshold": 0.25,
    "place_require_uv": False,
    "combo_require_uv": None,
    "er_mult_uv": 1.0,
    "er_mult_non_uv": 1.0,
    "prioritize_uv": False,
    "race_filter": None,
}


def compute_roles(race_df: pd.DataFrame, uv_threshold: float) -> pd.DataFrame:
    """馬番ごとの過小評価フラグ（uv）・人気順（pop_rank）・分類（role: A〜F）を返す

    市場の複勝率は複勝オッズ（odds 列）の逆数を払戻対象の頭数に正規化したもの。人気順は win_odds 列が
    全頭そろっていればその順、なければ複勝オッズの順。
    """
    from .market_value import classify_roles, place_odds_market_prob, popularity_rank, undervalue_score

    odds = race_df["odds"].to_numpy(dtype=float)
    mk = place_odds_market_prob(odds)
    uv = undervalue_score(race_df["win_place_prob"].to_numpy(dtype=float), mk, "logit") >= uv_threshold
    wo = race_df["win_odds"].to_numpy(dtype=float) if "win_odds" in race_df.columns else None
    rank = popularity_rank(wo if wo is not None and np.all(wo > 0) else odds)
    return pd.DataFrame({"horse_number": race_df["horse_number"].astype(int).to_numpy(), "uv": uv,
                         "pop_rank": rank, "role": classify_roles(rank, uv)})


def _allocate_bets(
    selected_bets: list[dict],
    budget_per_race: float,
    min_bet_amount: float,
) -> list[dict]:
    """
    選定済みbet候補にオッズ逆数比率で賭け金を配分する

    総予算 = budget_per_race を各betのオッズ逆数の比率で割り当てる。
    100円単位に切り捨て後、min_bet_amount 未満のbetは除外する。
    除外が発生した場合は残ったbetに対して予算を再配分し、
    追加の除外が発生しなくなるまで繰り返す（収束まで反復）。

    Args:
        selected_bets: betの候補リスト。各要素は少なくとも 'odds' キーを持つ dict
        budget_per_race: 1レースあたりの固定予算 (円)
        min_bet_amount: 最低賭け金 (円)

    Returns:
        bet_amount が付与され、min_bet_amount 以上のbetのみを含むリスト
    """
    if not selected_bets:
        return []

    active_bets = list(selected_bets)

    while active_bets:
        inv_odds = [1.0 / max(float(bet.get("odds", 1.0)), 0.01) for bet in active_bets]
        total_inv = sum(inv_odds)
        if total_inv <= 0:
            return []

        kept_bets = []
        for bet, inv in zip(active_bets, inv_odds):
            amt = float(np.floor(budget_per_race * inv / total_inv / 100.0) * 100.0)
            if amt >= min_bet_amount:
                kept_bets.append((bet, amt))

        if len(kept_bets) == len(active_bets):  # 除外なし → 収束
            return [dict(bet) | {"bet_amount": amt} for bet, amt in kept_bets]

        if not kept_bets:
            return []

        active_bets = [bet for bet, _ in kept_bets]

    return []


# 購入対象とする券種（enabled_bet_types 未指定時のデフォルト）
ALL_BET_TYPES: tuple[str, ...] = ("place", "wide", "umaren", "sanrenpuku")


def _pair_probability(
    use_harville: bool,
    top_prob_map: dict,
    q: np.ndarray | None,
    horse_idx: dict | None,
    h1: int,
    h2: int,
    gamma: float,
) -> float:
    """ワイドの同時確率を計算する（use_harvilleで独立積/Harvilleを切り替え）"""
    if use_harville:
        return pair_joint_probability(q, horse_idx[h1], horse_idx[h2], gamma=gamma)
    return float(top_prob_map.get(h1, 0)) * float(top_prob_map.get(h2, 0))


def _triple_probability(
    use_harville: bool,
    top_prob_map: dict,
    q: np.ndarray | None,
    horse_idx: dict | None,
    h1: int,
    h2: int,
    h3: int,
    gamma: float,
) -> float:
    """三連複の同時確率を計算する（use_harvilleで独立積/Harvilleを切り替え）"""
    if use_harville:
        return triple_joint_probability(
            q, horse_idx[h1], horse_idx[h2], horse_idx[h3], gamma=gamma
        )
    return (
        float(top_prob_map.get(h1, 0))
        * float(top_prob_map.get(h2, 0))
        * float(top_prob_map.get(h3, 0))
    )


def select_base_bets(
    race_df: pd.DataFrame,
    combo_odds_df: pd.DataFrame | None,
    expected_return_threshold: float,
    top_n: int = 5,
    min_prob_threshold: float = 0.0,
    prob_weight_r: float = 1.0,
    max_wide_odds: float | None = None,
    enabled_bet_types: list[str] | None = None,
    gamma: float = 1.0,
    use_harville: bool = False,
    role_options: dict | None = None,
) -> list[dict]:
    """
    複勝/ワイド/三連複/馬連の候補を選定する（配分前）

    ワイドが選定された組み合わせには必ず馬連を追加する。

    Args:
        race_df: レースの予測データ DataFrame
            必須カラム: horse_id, horse_number, win_place_prob, odds（複勝オッズ）
        combo_odds_df: コンボオッズ DataFrame
            カラム: bet_type, horse_number_1, horse_number_2, horse_number_3, odds_value
            None または空の場合は複勝のみ選定
        expected_return_threshold: 期待回収率の最低閾値
        top_n: 組み合わせ候補とする上位馬数
        min_prob_threshold: 最低複勝率フィルタ基準（出走頭数18頭換算）。
            実際の比較値: prob × N/18 >= min_prob_threshold（N = 出走頭数）
            少頭数レースでは理論複勝率が高くなるため、頭数で補正した上で基準と比較する。
            複勝単体買いだけでなく、ワイド・三連複の候補馬（top_n）にも同フィルタを適用する。
        prob_weight_r: 選定スコアの確率ウェイト係数。スコア = odds * prob^r
            r=1 で通常の期待値と同等。r>1 で高確率馬が有利になる
        max_wide_odds: ワイド購入の上限オッズ。これを超えるワイドはスキップ（馬連も連動スキップ）。
            None の場合は上限なし
        enabled_bet_types: 購入対象とする券種のリスト（place/wide/umaren/sanrenpuku）。
            None の場合は全券種。三連複を除外したい場合は ["place", "wide", "umaren"] を指定。
        gamma: ワイド・三連複の同時確率計算（Harvilleモデル）に使うHenery補正の指数。
            1.0で素のHarville。1未満で本命の優位性を割り引き、下位人気の同時確率を引き上げる。
            use_harville=False の場合は無視される
        use_harville: True でワイド・三連複の同時確率をHarvilleモデルで計算する。
            False（デフォルト）では従来の独立積（prob_i * prob_j 等）を使う。
            独立積は複勝圏の椅子が3つしかないという排他性を無視するため理論値からズレるが、
            実バックテストでは的中率・ドローダウンとのトレードオフがあり、本番のデフォルトは
            引き続き独立積（False）としている
        role_options: 人気と過小評価の分類を足すオプション（Issue #518・DEFAULT_ROLE_OPTIONS を参照）。
            None（デフォルト）では使わず、今の買い目と完全に一致する

    Returns:
        bet dict のリスト（bet_amount は未設定）
    """
    if len(race_df) == 0:
        return []

    ro = None
    uv_set: set[int] = set()
    if role_options is not None:
        ro = {**DEFAULT_ROLE_OPTIONS, **role_options}
        roles = compute_roles(race_df, ro["uv_threshold"])
        uv_set = set(roles.loc[roles["uv"], "horse_number"].tolist())
        present = set(roles["role"])
        if ro["race_filter"] in ("need_A", "skip_all_B") and "A" not in present:
            return []
        if ro["race_filter"] == "need_A_or_E" and not ({"A", "E"} & present):
            return []

    def _er(horses: list[int]) -> float:
        """② 過小評価の馬を含むかどうかで期待値の閾値を変える"""
        if ro is None:
            return expected_return_threshold
        mult = ro["er_mult_uv"] if any(h in uv_set for h in horses) else ro["er_mult_non_uv"]
        return expected_return_threshold * mult

    def _uv_ok(horses: list[int]) -> bool:
        """① 組に過小評価の馬を含むものだけ残す"""
        if ro is None or ro["combo_require_uv"] is None:
            return True
        if ro["combo_require_uv"] == "all":
            return all(h in uv_set for h in horses)
        return any(h in uv_set for h in horses)

    enabled = set(enabled_bet_types) if enabled_bet_types is not None else set(ALL_BET_TYPES)

    # 選定スコア (odds * prob^r) 降順でソート
    df_sorted = race_df.copy()
    df_sorted["_selection_score"] = (
        df_sorted["odds"] * df_sorted["win_place_prob"].pow(prob_weight_r)
    )
    sorted_df = df_sorted.sort_values("_selection_score", ascending=False).drop(
        columns=["_selection_score"]
    )

    # 複勝候補選定（min_prob_threshold 以上の馬のみ軸馬として選定）
    # 出走頭数補正: prob × N/18 >= min_prob_threshold
    N = len(race_df)
    place_bets = []
    for _, row in sorted_df.iterrows():
        if "place" not in enabled:
            break
        prob = float(row["win_place_prob"])
        place_odds = float(row["odds"])
        if prob * N / 18 < min_prob_threshold:
            continue
        hn = int(row["horse_number"])
        if ro is not None and ro["place_require_uv"] and hn not in uv_set:
            continue
        if prob * place_odds > _er([hn]):
            place_bets.append({
                "bet_type": "place",
                "horse_numbers": [int(row["horse_number"])],
                "horse_id": str(row["horse_id"]),
                "odds": place_odds,
            })

    # top_n頭候補（min_prob_threshold フィルタ適用済みの馬から上位N頭を選択）
    if min_prob_threshold > 0:
        candidates_df = sorted_df[
            sorted_df["win_place_prob"] * N / 18 >= min_prob_threshold
        ]
    else:
        candidates_df = sorted_df
    if ro is not None and ro["prioritize_uv"]:
        # ③ 過小評価の馬を先に（同じ群の中は今と同じ選定スコア順）
        is_uv = candidates_df["horse_number"].astype(int).isin(uv_set)
        candidates_df = pd.concat([candidates_df[is_uv], candidates_df[~is_uv]])
    top_candidates = candidates_df.head(top_n)
    top_horse_numbers = top_candidates["horse_number"].tolist()

    combo_bets = []

    # combo_odds_dfがある場合のみワイド/三連複/馬連を選定
    has_combo = (
        combo_odds_df is not None
        and isinstance(combo_odds_df, pd.DataFrame)
        and len(combo_odds_df) > 0
    )

    if has_combo:
        q: np.ndarray | None = None
        horse_idx: dict | None = None
        top_prob_map: dict = {}
        if use_harville:
            # ワイド・三連複の同時確率はレース全馬（top_n絞り込み前）の複勝率から
            # Harvilleモデルで計算する。独立積（prob_i * prob_j）は「複勝圏の椅子は
            # 3つしかない」という排他性を無視するため、理論値からズレる。
            race_horse_numbers = sorted_df["horse_number"].tolist()
            race_place_probs = np.asarray(sorted_df["win_place_prob"].tolist(), dtype=float)
            # sorted_df は上流の dropna（オッズ欠損等）で一部の馬が除外されている
            # ことがあり、その場合 sum(race_place_probs) が 3 から乖離する
            # （Harvilleモデルはsum=3の前提で成立するため、欠損馬の分を除いた
            # 残り馬の中でsum=3になるよう再正規化する近似を行う）。
            probs_sum = race_place_probs.sum()
            if len(race_place_probs) >= 3 and probs_sum > 0:
                race_place_probs = np.clip(race_place_probs * (3.0 / probs_sum), None, 0.99)
            q = np.asarray(
                _invert_win_probabilities_cached(tuple(race_place_probs.tolist()), gamma)
            )
            horse_idx = {hn: i for i, hn in enumerate(race_horse_numbers)}
        else:
            top_prob_map = dict(zip(
                top_candidates["horse_number"].tolist(),
                top_candidates["win_place_prob"].tolist(),
            ))

        # ワイド
        wide_df = combo_odds_df[combo_odds_df["bet_type"] == "wide"]
        selected_wide_pairs: list[tuple[int, int]] = []
        for _, row in wide_df.iterrows():
            h1 = int(row["horse_number_1"])
            h2 = int(row["horse_number_2"])
            if h1 not in top_horse_numbers or h2 not in top_horse_numbers:
                continue
            wide_odds = float(row["odds_value"])
            if max_wide_odds is not None and wide_odds > max_wide_odds:
                continue
            pair_prob = _pair_probability(use_harville, top_prob_map, q, horse_idx, h1, h2, gamma)
            if pair_prob * wide_odds > _er([h1, h2]) and _uv_ok([h1, h2]):
                pair = tuple(sorted([h1, h2]))
                # ワイド券の購入は "wide" 有効時のみ。ただしペア自体は馬連選定に使うため
                # selected_wide_pairs には常に追加する。
                if "wide" in enabled:
                    combo_bets.append({
                        "bet_type": "wide",
                        "horse_numbers": list(pair),
                        "horse_id": None,
                        "odds": wide_odds,
                    })
                selected_wide_pairs.append(pair)

        # 馬連: ワイドで選定した組み合わせに必ず追加
        if "umaren" in enabled and selected_wide_pairs:
            umaren_df = combo_odds_df[combo_odds_df["bet_type"] == "umaren"]
            for h1, h2 in selected_wide_pairs:
                match = umaren_df[
                    (umaren_df["horse_number_1"] == h1) & (umaren_df["horse_number_2"] == h2)
                ]
                if match.empty:
                    match = umaren_df[
                        (umaren_df["horse_number_1"] == h2) & (umaren_df["horse_number_2"] == h1)
                    ]
                if not match.empty:
                    umaren_odds = float(match.iloc[0]["odds_value"])
                    combo_bets.append({
                        "bet_type": "umaren",
                        "horse_numbers": sorted([h1, h2]),
                        "horse_id": None,
                        "odds": umaren_odds,
                    })

        # 三連複（"sanrenpuku" 有効時のみ生成）
        san_df = (
            combo_odds_df[combo_odds_df["bet_type"] == "sanrenpuku"]
            if "sanrenpuku" in enabled
            else combo_odds_df.iloc[0:0]
        )
        for _, row in san_df.iterrows():
            h1 = int(row["horse_number_1"])
            h2 = int(row["horse_number_2"])
            h3_raw = row.get("horse_number_3", None)
            if pd.isna(h3_raw):
                continue
            h3 = int(h3_raw)
            if h1 not in top_horse_numbers or h2 not in top_horse_numbers or h3 not in top_horse_numbers:
                continue
            san_odds = float(row["odds_value"])
            triple_prob = _triple_probability(
                use_harville, top_prob_map, q, horse_idx, h1, h2, h3, gamma
            )
            if triple_prob * san_odds > _er([h1, h2, h3]) and _uv_ok([h1, h2, h3]):
                combo_bets.append({
                    "bet_type": "sanrenpuku",
                    "horse_numbers": sorted([h1, h2, h3]),
                    "horse_id": None,
                    "odds": san_odds,
                })

    return place_bets + combo_bets


def select_bets_for_race(
    race_df: pd.DataFrame,
    combo_odds_df: pd.DataFrame | None = None,
    budget_per_race: float = 3000.0,
    expected_return_threshold: float = 1.2,
    min_bet_amount: float = 100.0,
    top_n: int = 5,
    min_prob_threshold: float = 0.0,
    prob_weight_r: float = 1.0,
    max_wide_odds: float | None = None,
    enabled_bet_types: list[str] | None = None,
    gamma: float = 1.0,
    use_harville: bool = False,
    role_options: dict | None = None,
    # 後方互換性のための旧パラメータ（無視される）
    p1: float | None = None,
    top_n_dominant: int | None = None,
    top_n_standard: int | None = None,
    prob_weight_r_dominant: float | None = None,
    prob_weight_r_standard: float | None = None,
    capital: float | None = None,
    max_bet_ratio: float | None = None,
) -> list[dict]:
    """
    全レース統一ロジックで最適な投資戦略を選定する（統合関数）

    複勝＋ワイド＋三連複を選定し、ワイドが選定された組み合わせには馬連を自動追加する。
    パターン分類（突出型/標準型）は廃止し、全レースを同一ロジックで処理する。

    Args:
        race_df: レースの予測データ DataFrame
            必須カラム: horse_id, horse_number, win_place_prob, odds
        combo_odds_df: コンボオッズ DataFrame（None の場合は複勝のみ）
        budget_per_race: 1レースあたりの固定予算 (円)
        expected_return_threshold: 期待回収率閾値
        min_bet_amount: 最低賭け金 (円)
        top_n: ワイド/三連複/馬連の候補数
        min_prob_threshold: 軸馬の最低複勝率（複勝単体買いの最低条件）
        prob_weight_r: 選定スコアの確率ウェイト係数（odds * prob^r）
        max_wide_odds: ワイド購入の上限オッズ（None で無制限）。馬連も連動してスキップ
        enabled_bet_types: 購入対象の券種リスト（place/wide/umaren/sanrenpuku）。
            None で全券種。三連複除外時は ["place", "wide", "umaren"] を指定。
        gamma: ワイド・三連複の同時確率計算に使うHenery補正の指数（1.0で素のHarville）。
            use_harville=False の場合は無視される
        use_harville: True でワイド・三連複の同時確率をHarvilleモデルで計算する
            （デフォルトFalse=従来の独立積を使用。詳細は select_base_bets を参照）
        role_options: 人気と過小評価の分類を足すオプション（Issue #518）。None で今の買い目と一致
        p1: 廃止済み（無視される）
        top_n_dominant: 廃止済み（無視される）
        top_n_standard: 廃止済み（無視される）
        prob_weight_r_dominant: 廃止済み（無視される）
        prob_weight_r_standard: 廃止済み（無視される）

    Returns:
        賭け選定リスト（bet_amount 付き）

    Raises:
        ValueError: race_df が 3 頭未満の場合
    """
    if len(race_df) < 3:
        raise ValueError(
            f"race_df は最低 3 頭必要です（現在: {len(race_df)} 頭）"
        )

    # combo_odds_dfがNoneの場合は空DataFrameとして扱う
    if combo_odds_df is None:
        combo_odds_df = pd.DataFrame()

    # NaN オッズを除外
    valid_df = race_df.dropna(subset=["win_place_prob", "odds"]).copy()
    valid_df = valid_df[pd.to_numeric(valid_df["odds"], errors="coerce") > 0]

    if len(valid_df) < 3:
        probs_for_check = race_df["win_place_prob"].dropna().tolist()
        if len(probs_for_check) < 3:
            raise ValueError(
                f"有効な複勝率データが 3 頭未満です（現在: {len(probs_for_check)} 頭）"
            )

    # ベースベット選定（複勝＋ワイド＋三連複＋馬連）
    all_bets = select_base_bets(
        race_df=valid_df,
        combo_odds_df=combo_odds_df,
        expected_return_threshold=expected_return_threshold,
        top_n=top_n,
        min_prob_threshold=min_prob_threshold,
        prob_weight_r=prob_weight_r,
        max_wide_odds=max_wide_odds,
        enabled_bet_types=enabled_bet_types,
        gamma=gamma,
        use_harville=use_harville,
        role_options=role_options,
    )

    # 同一 (bet_type, horse_numbers) の重複排除（先着優先）
    seen: set[tuple] = set()
    deduped_bets = []
    for bet in all_bets:
        key = (bet["bet_type"], frozenset(bet["horse_numbers"]))
        if key not in seen:
            seen.add(key)
            deduped_bets.append(bet)

    # 賭け金配分
    return _allocate_bets(
        selected_bets=deduped_bets,
        budget_per_race=budget_per_race,
        min_bet_amount=min_bet_amount,
    )
