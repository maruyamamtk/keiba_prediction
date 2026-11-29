"""適性判定の照合レポート用データ（Claude の検索付き判定を正解として、旧ロジック・新ロジック・Gemini を比べる）。

入力:
  --claude  llm_check.py import の出力先（正解）
  --gemini  llm_check.py run の出力先（参考。2つ目の判定者）
  --oof     aptitude_calibrated.py の採点用予測（*_oof.json。交差検証の外側での予測）
  --horse-json / --ped-json  PR のスコア（旧ロジック。horse_scores_pct.json / pedigree_scores_pct.json）
  --v2-json  aptitude_v2.py の出力（既存ロジック ver2。省略可）
出力: --out-json（レポートが読む check.json）
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import pandas as pd

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_types import race_type  # noqa: E402
from llm_check import our_levels  # noqa: E402

AXES = ["x_growth", "x_surface", "x_distance", "x_agari", "x_lap", "x_time", "x_slope", "x_left", "x_straight"]
GROUP = {"horse": "horse", "sire": "pedigree", "broodmare_sire": "pedigree"}


def load(d: Path) -> dict:
    out = {}
    for p in sorted((d / "responses").glob("*.json")):
        x = json.loads(p.read_text())
        if x.get("parsed"):
            out[(x["target"]["kind"], x["target"]["name"])] = (x["target"], x["parsed"])
    return out


def kappa(pairs: list[tuple]) -> float | None:
    n = len(pairs)
    if not n:
        return None
    labels = {v for p in pairs for v in p}
    po = sum(a == b for a, b in pairs) / n
    pe = sum((sum(a == l for a, _ in pairs) / n) * (sum(b == l for _, b in pairs) / n) for l in labels)
    return round((po - pe) / (1 - pe), 3) if pe < 1 else None


def main() -> None:
    p = argparse.ArgumentParser()
    for a in ("--claude", "--gemini", "--oof", "--horse-json", "--ped-json", "--out-json"):
        p.add_argument(a, type=Path, required=True)
    p.add_argument("--v2-json", type=Path)
    args = p.parse_args()
    v2 = json.loads(args.v2_json.read_text()) if args.v2_json else None
    whos = ("old", "v2", "new", "gemini") if v2 else ("old", "new", "gemini")
    C, G = load(args.claude), load(args.gemini)
    oof = {(r["kind"], r["name"]): r for r in json.loads(args.oof.read_text())}
    scores = (json.loads(args.horse_json.read_text()), json.loads(args.ped_json.read_text()))

    details = []
    for key, (t, lab) in sorted(C.items(), key=lambda kv: (kv[0][0], kv[0][1])):
        old = our_levels(scores, t)
        new = oof.get(key)
        gem = G.get(key, (None, None))[1]
        row = {"kind": t["kind"], "name": t["name"], "category": t["category"], "claude": {}, "old": {}, "new": {}, "gemini": {}}
        if v2:
            v = v2[t["kind"]].get(str(t["id"]), {}).get(t["category"])
            row["v2"] = {a: (None if v is None else v["levels"][a]) for a in AXES}
            row["v2"]["race_type"] = None if v is None else v["type_key"]
        for a in AXES:
            row["claude"][a] = lab.get(a)
            # 旧ロジックの距離は「向き」なので、距離帯の正解とは比べられない
            row["old"][a] = None if (old is None or a == "x_distance") else old["levels"][a]
            row["new"][a] = None if new is None else int(new[a])
            row["gemini"][a] = None if (gem is None or a == "x_distance") else gem.get(a)
        row["claude"]["race_type"] = race_type(lab["x_agari"], lab["x_lap"], lab["x_time"], 0.5)["key"]
        row["old"]["race_type"] = None if old is None else old["type_key"]
        row["new"]["race_type"] = None if new is None else new["race_type"]
        row["gemini"]["race_type"] = None if gem is None else race_type(gem["x_agari"], gem["x_lap"], gem["x_time"], 0.5)["key"]
        details.append(row)

    summary = {}
    for grp in ("horse", "pedigree", "all"):
        rows = [r for r in details if grp == "all" or GROUP[r["kind"]] == grp]
        res = {}
        for a in AXES + ["race_type"]:
            truth = [r["claude"][a] for r in rows]
            maj = pd.Series(truth).value_counts(normalize=True).iloc[0] if truth else None
            ent = {"n": len(rows), "majority": round(float(maj), 3) if maj is not None else None}
            for who in whos:
                pairs = [(r[who][a], r["claude"][a]) for r in rows if r[who][a] is not None]
                ent[who] = {
                    "n": len(pairs),
                    "accuracy": round(sum(x == y for x, y in pairs) / len(pairs), 3) if pairs else None,
                    "kappa": kappa(pairs),
                    "confusion": {f"{x}|{y}": sum(1 for p in pairs if p == (x, y)) for x, y in set(pairs)},
                }
            res[a] = ent
        summary[grp] = res
    args.out_json.write_text(json.dumps({"summary": summary, "details": details, "axes": AXES, "whos": list(whos)}, ensure_ascii=False, indent=1, default=str))
    print("wrote", args.out_json, len(details))
    for grp in ("horse", "pedigree"):
        print("==", grp)
        for a in AXES + ["race_type"]:
            e = summary[grp][a]
            v2s = f"  ver2 {e['v2']['accuracy']}" if v2 else ""
            print(f"  {a:11s} 多数派 {e['majority']}  旧 {e['old']['accuracy']}{v2s}  新(CV) {e['new']['accuracy']}  Gemini {e['gemini']['accuracy']}")


if __name__ == "__main__":
    main()
