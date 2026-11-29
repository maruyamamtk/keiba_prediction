"""9変数とレース展開タイプの整合性チェック（Gemini による独立判定との一致率）（Issue #474/#475）。

レポートの対象（2020年以降の G1 勝ち馬・主要な父馬・母父馬）について、Gemini に「どちらの条件で好走すると
考えられるか」を判定させ、このリポジトリの分類（高低・レース展開タイプ）との一致率を出す。

- Gemini には馬名と、取り違えを防ぐための父・母父だけを渡す。こちらのスコアや戦績は渡さない
  （渡すと、こちらの数字を読んで答えるので一致率が見かけ上高くなる）
- 判断材料は「血統」「競馬評論家の意見」「その馬の過去のパフォーマンス」。Google 検索の根拠付けを使う
- レース展開タイプは、Gemini の「上がり・ペース・全体時計」の答えから、こちらと同じ判定（aptitude_types.race_type）で求める

使い方:
    GEMINI_API_KEY=... .venv/bin/python scripts/aptitude/llm_check.py run \\
        --horse-json <horse_scores_pct.json> --ped-json <pedigree_scores_pct.json> --out-dir <出力先>
    .venv/bin/python scripts/aptitude/llm_check.py evaluate --out-dir <出力先> \\
        --scores idm=<horse_scores_idm.json>,<pedigree_scores_idm.json> pct=<horse_scores_pct.json>,<pedigree_scores_pct.json>
"""

from __future__ import annotations

import argparse
import concurrent.futures as cf
import json
import logging
import os
import re
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aptitude_types import race_type  # noqa: E402

logger = logging.getLogger(__name__)

API = "https://generativelanguage.googleapis.com/v1beta/models/{model}:generateContent"

# 変数: (このリポジトリの軸, 左の条件, 右の条件)。左 = −1 / 右 = +1 / どちらでもない = 0
VARIABLES = [
    ("x_growth", "早熟", "晩成"),
    ("x_surface", "芝", "ダート"),
    ("x_distance", "短距離", "長距離"),
    ("x_agari", "上がり速い", "上がりかかる"),
    ("x_lap", "スロー", "ハイペース"),
    ("x_time", "時計が速い（高速馬場）", "時計がかかる（時計のかかる馬場）"),
    ("x_slope", "平坦", "急坂"),
    ("x_left", "右回り", "左回り"),
    ("x_straight", "小回り", "直線長い"),
]
NEUTRAL = "どちらでもない"

# 距離は「向き」ではなく「最も得意な距離帯」で答えてもらう（2026-11-30 変更）。境界はレポートのカテゴリと同じ。
# 値: 1〜4（帯の番号）/ 0（どちらでもない）。ダートのカテゴリは 1400m 未満 / 以上の2つなので、比べるときは 2〜4 を1つにまとめる
DISTANCE_KEY = "得意な距離帯"
DISTANCE_BANDS = ["1400m未満", "1400〜1799m", "1800〜2199m", "2200m以上"]

PROMPT_HORSE = """これから重賞馬を1頭ピックアップするので、下記のそれぞれについて、どちらの条件で好走すると考えられるかを判定してください（"どちらでもない"という選択肢もありです）。

対象: {name}（父 {sire}、母父 {bms}）

{items}

判断は「血統」「競馬評論家の意見」「その馬の過去のパフォーマンス」から総合的に判断すること。
はっきりした傾向が見られないものは "どちらでもない" としてください。

回答は次の JSON だけを出力してください（説明文は不要）。各値は、示した3つの選択肢のどれかと一字一句同じ文字列にすること。
{schema}"""

PROMPT_SIRE = """これから競走馬の{role}を1頭ピックアップするので、その{role}の産駒（{role_note}）が、下記のそれぞれについて、どちらの条件で好走しやすいと考えられるかを判定してください（"どちらでもない"という選択肢もありです）。

対象: {name}（{role}として）

{items}

判断は「血統」「競馬評論家の意見」「産駒の過去のパフォーマンス」から総合的に判断すること。
はっきりした傾向が見られないものは "どちらでもない" としてください。

回答は次の JSON だけを出力してください（説明文は不要）。各値は、示した3つの選択肢のどれかと一字一句同じ文字列にすること。
{schema}"""


def build_prompt(target: dict) -> str:
    items = "\n".join(f"- {left} ⇄ {right}" for _, left, right in VARIABLES)
    schema = "{\n" + ",\n".join(f'  "{left}⇄{right}": "{left}" | "{right}" | "{NEUTRAL}"' for _, left, right in VARIABLES) + "\n}"
    if target["kind"] == "horse":
        return PROMPT_HORSE.format(name=target["name"], sire=target.get("sire") or "不明", bms=target.get("bms") or "不明", items=items, schema=schema)
    role, note = ("種牡馬", "その馬を父に持つ馬") if target["kind"] == "sire" else ("母父", "その馬を母の父に持つ馬")
    return PROMPT_SIRE.format(role=role, role_note=note, name=target["name"], items=items, schema=schema)


def parse_answer(text: str) -> dict[str, int] | None:
    """Gemini の回答（JSON）を {軸: -1/0/+1} にする。読めない項目は None。"""
    m = re.search(r"\{.*\}", text, re.S)
    if not m:
        return None
    try:
        raw = json.loads(m.group(0))
    except json.JSONDecodeError:
        return None
    out = {}
    for ax, left, right in VARIABLES:
        if ax == "x_distance" and DISTANCE_KEY in raw:
            v = str(raw.get(DISTANCE_KEY, "")).strip()
            out[ax] = DISTANCE_BANDS.index(v) + 1 if v in DISTANCE_BANDS else 0 if v == NEUTRAL else None
            continue
        v = str(raw.get(f"{left}⇄{right}", "")).strip()
        out[ax] = -1 if v == left else 1 if v == right else 0 if v == NEUTRAL else None
    return out


def call_gemini(prompt: str, key: str, model: str, grounding: bool, retries: int = 5) -> tuple[str, dict]:
    """回答の本文と、費用の計算に使うメタ情報（トークン数・検索クエリ・実際のモデル名）を返す。"""
    body = {"contents": [{"role": "user", "parts": [{"text": prompt}]}], "generationConfig": {"temperature": 0}}
    if grounding:
        body["tools"] = [{"google_search": {}}]
    req = urllib.request.Request(
        API.format(model=model), data=json.dumps(body).encode(), method="POST",
        headers={"Content-Type": "application/json", "x-goog-api-key": key},
    )
    for attempt in range(retries):
        try:
            with urllib.request.urlopen(req, timeout=180) as r:
                d = json.load(r)
            cand = d["candidates"][0]
            parts = cand["content"].get("parts", [])
            meta = {
                "usage": d.get("usageMetadata", {}),
                "model_version": d.get("modelVersion"),
                "search_queries": (cand.get("groundingMetadata") or {}).get("webSearchQueries", []),
            }
            return "".join(p.get("text", "") for p in parts), meta
        except urllib.error.HTTPError as e:
            msg = e.read().decode(errors="replace")[:300]
            if e.code in (429, 500, 502, 503, 504) and attempt < retries - 1:
                wait = 10 * (attempt + 1)
                logger.warning("HTTP %s, %ds 後に再試行: %s", e.code, wait, msg[:120])
                time.sleep(wait)
                continue
            raise RuntimeError(f"HTTP {e.code}: {msg}") from e
        except (urllib.error.URLError, TimeoutError, KeyError) as e:
            if attempt < retries - 1:
                time.sleep(10 * (attempt + 1))
                continue
            raise RuntimeError(str(e)) from e
    raise RuntimeError("retries exhausted")


def build_targets(horse_json: Path, ped_json: Path) -> list[dict]:
    """レポートの対象: G1 勝ち馬（主カテゴリ = その馬の出走が最も多いカテゴリ）と、主要な父馬・母父馬。"""
    H = json.loads(horse_json.read_text())
    P = json.loads(ped_json.read_text())
    horses: dict[str, dict] = {}
    for cat, s in H["categories"].items():
        for h in s["horses"]:
            if not any(w["grade"] == "G1" for w in h["wins"]):
                continue
            cur = horses.get(h["horse_id"])
            if cur is None or h["n_runs"] > cur["n_runs"]:
                horses[h["horse_id"]] = {"kind": "horse", "id": h["horse_id"], "name": h["name"], "sire": h["sire"], "bms": h["bms"],
                                         "category": cat, "n_runs": h["n_runs"]}
    targets = sorted(horses.values(), key=lambda t: t["name"])
    for kind in ("sire", "broodmare_sire"):
        best: dict[str, dict] = {}
        for cat, s in P["entities"][kind]["categories"].items():
            rows = {r["name"]: r["n_runs"] for r in s["major"]}
            for t in s["types"].values():
                for m in t["members"][:8]:
                    rows.setdefault(m["name"], m["n_runs"])
            for name, n in rows.items():
                if name not in best or n > best[name]["n_runs"]:
                    best[name] = {"kind": kind, "id": name, "name": name, "category": cat, "n_runs": n}
        targets += sorted(best.values(), key=lambda t: t["name"])
    return targets


def cmd_run(args: argparse.Namespace) -> None:
    key = os.environ.get("GEMINI_API_KEY") or (args.key_file.read_text().strip() if args.key_file else "")
    if not key and not args.dry_run:
        sys.exit("GEMINI_API_KEY（または --key-file）が必要です")
    out = args.out_dir
    (out / "responses").mkdir(parents=True, exist_ok=True)
    targets = build_targets(args.horse_json, args.ped_json)
    if args.only:
        targets = [t for t in targets if t["name"] in set(args.only)]
    if args.limit:
        targets = targets[: args.limit]
    (out / "targets.json").write_text(json.dumps(targets, ensure_ascii=False, indent=1))
    logger.info("targets: %d", len(targets))
    if args.dry_run:
        print(build_prompt(targets[0]))
        return

    def work(t: dict) -> tuple[str, bool]:
        path = out / "responses" / f"{t['kind']}__{re.sub(r'[^0-9A-Za-zぁ-んァ-ヶ一-龠ー]', '_', t['id'])}.json"
        if not args.force and path.exists() and json.loads(path.read_text()).get("parsed"):
            return t["name"], True  # 取得済み（途中から再開できるように）
        prompt = build_prompt(t)
        text, meta = call_gemini(prompt, key, args.model, not args.no_grounding)
        parsed = parse_answer(text)
        path.write_text(json.dumps({"target": t, "model": args.model, "grounding": not args.no_grounding,
                                    "prompt": prompt, "text": text, "parsed": parsed, "meta": meta}, ensure_ascii=False, indent=1))
        return t["name"], parsed is not None and all(v is not None for v in parsed.values())

    ok = ng = 0
    with cf.ThreadPoolExecutor(max_workers=args.workers) as ex:
        for fut in cf.as_completed([ex.submit(work, t) for t in targets]):
            try:
                name, good = fut.result()
                ok += good
                ng += not good
                if not good:
                    logger.warning("回答を読めない項目あり: %s", name)
            except Exception as e:  # noqa: BLE001
                ng += 1
                logger.error("失敗: %s", e)
            if (ok + ng) % 20 == 0:
                logger.info("進捗 %d/%d", ok + ng, len(targets))
    logger.info("完了: 読めた %d / 問題あり %d", ok, ng)


def our_levels(scores: dict[str, tuple[dict, dict]], t: dict) -> dict | None:
    """このリポジトリ側の高低とタイプ（対象の主カテゴリの値）。"""
    H, P = scores
    if t["kind"] == "horse":
        rows = [h for h in H["categories"][t["category"]]["horses"] if h["horse_id"] == t["id"]]
    else:
        cat = P["entities"][t["kind"]]["categories"][t["category"]]
        # 主要な40頭にいなければ、タイプごとの代表から探す
        rows = [r for r in cat["major"] if r["name"] == t["name"]] or (
            [cat["levels_all"][t["name"]]] if t["name"] in cat.get("levels_all", {}) else [])
    if not rows:
        return None
    r = rows[0]
    return {"levels": r["levels"], "type_key": r["type_key"], "type_cands": r["type_cands"]}


def cohen_kappa(pairs: list[tuple]) -> float | None:
    """2人の判定（ここでは Gemini とこのリポジトリ）の一致度から、偶然の一致を除いたもの。"""
    n = len(pairs)
    if n == 0:
        return None
    labels = sorted({x for p in pairs for x in p}, key=str)
    po = sum(a == b for a, b in pairs) / n
    pe = sum((sum(a == l for a, _ in pairs) / n) * (sum(b == l for _, b in pairs) / n) for l in labels)
    return round((po - pe) / (1 - pe), 3) if pe < 1 else None


def cmd_evaluate(args: argparse.Namespace) -> None:
    out = args.out_dir
    answers = [d for p in sorted((out / "responses").glob("*.json")) if (d := json.loads(p.read_text())).get("parsed")]
    logger.info("回答: %d", len(answers))
    axes = [ax for ax, _, _ in VARIABLES]
    report = {"n_answers": len(answers), "model": answers[0]["model"] if answers else None,
              "variables": [{"axis": ax, "left": l, "right": r} for ax, l, r in VARIABLES],
              "measures": {}, "details": {}}
    for spec in args.scores:
        measure, files = spec.split("=")
        hj, pj = files.split(",")
        scores = (json.loads(Path(hj).read_text()), json.loads(Path(pj).read_text()))
        pairs = {k: {a: [] for a in axes + ["race_type"]} for k in ("horse", "sire", "broodmare_sire", "all")}
        overlap = {k: [0, 0] for k in pairs}
        details = []
        for d in answers:
            t, llm = d["target"], d["parsed"]
            ours = our_levels(scores, t)
            if ours is None:
                continue
            row = {"kind": t["kind"], "name": t["name"], "category": t["category"], "llm": {}, "ours": {}}
            for a in axes:
                row["ours"][a] = ours["levels"][a]
                row["llm"][a] = llm.get(a)
                if llm.get(a) is None:
                    continue
                for k in (t["kind"], "all"):
                    pairs[k][a].append((llm[a], ours["levels"][a]))
            row["ours"]["race_type"] = ours["type_key"]
            if all(llm.get(a) is not None for a in ("x_agari", "x_lap", "x_time")):
                lt = race_type(llm["x_agari"], llm["x_lap"], llm["x_time"], 0.5)
                row["llm"]["race_type"] = lt["key"]
                for k in (t["kind"], "all"):
                    pairs[k]["race_type"].append((lt["key"], ours["type_key"]))
                    if lt["key"] != "unclear" and ours["type_key"] != "unclear":
                        overlap[k][0] += 1
                        overlap[k][1] += bool(set(lt["cands"]) & set(ours["type_cands"]))
            details.append(row)
        res = {}
        for k, by_axis in pairs.items():
            res[k] = {}
            for a, ps in by_axis.items():
                n = len(ps)
                dir_ps = [(g, o) for g, o in ps if g not in (0, "mid1", "unclear") and o not in (0, "mid1", "unclear")]
                conf = {}
                for g, o in ps:
                    conf[f"{g}|{o}"] = conf.get(f"{g}|{o}", 0) + 1
                res[k][a] = {
                    "n": n,
                    "accuracy": round(sum(g == o for g, o in ps) / n, 3) if n else None,
                    "kappa": cohen_kappa(ps),
                    "n_dir": len(dir_ps),
                    "direction_accuracy": round(sum(g == o for g, o in dir_ps) / len(dir_ps), 3) if dir_ps else None,
                    "llm_neutral_rate": round(sum(g in (0, "mid1", "unclear") for g, _ in ps) / n, 3) if n else None,
                    "ours_neutral_rate": round(sum(o in (0, "mid1", "unclear") for _, o in ps) / n, 3) if n else None,
                    "confusion": conf,
                }
                if a == "race_type":
                    res[k][a]["n_overlap"], c = overlap[k]
                    res[k][a]["overlap_accuracy"] = round(c / overlap[k][0], 3) if overlap[k][0] else None
        report["measures"][measure] = res
        report["details"][measure] = details
    (out / "evaluation.json").write_text(json.dumps(report, ensure_ascii=False, indent=1))
    logger.info("wrote %s", out / "evaluation.json")
    names = {ax: f"{l}⇄{r}" for ax, l, r in VARIABLES} | {"race_type": "レース展開タイプ"}
    for measure, res in report["measures"].items():
        print(f"\n== 物差し: {measure}（3区分一致率 / κ / 向き一致率）")
        for a in axes + ["race_type"]:
            print(names[a], " | ".join(f"{k}: {res[k][a]['accuracy']} / {res[k][a]['kappa']} / {res[k][a]['direction_accuracy']}"
                                     for k in ("horse", "sire", "broodmare_sire", "all")))


def cmd_cost(args: argparse.Namespace) -> None:
    """保存したメタ情報から、1件あたりのトークン数と検索クエリ数を集計する。"""
    metas = [d["meta"] for p in sorted((args.out_dir / "responses").glob("*.json")) if (d := json.loads(p.read_text())).get("meta")]
    if not metas:
        sys.exit("メタ情報（meta）を保存した回答がありません")
    keys = ["promptTokenCount", "candidatesTokenCount", "thoughtsTokenCount", "toolUsePromptTokenCount", "totalTokenCount"]
    avg = {k: round(sum(m["usage"].get(k, 0) for m in metas) / len(metas), 1) for k in keys}
    avg["search_queries"] = round(sum(len(m["search_queries"]) for m in metas) / len(metas), 2)
    avg["grounded_share"] = round(sum(bool(m["search_queries"]) for m in metas) / len(metas), 3)
    print(json.dumps({"n_with_meta": len(metas), "model_versions": sorted({m.get("model_version") or "" for m in metas}), "average": avg},
                     ensure_ascii=False, indent=1))


def cmd_import(args: argparse.Namespace) -> None:
    """Claude のサブエージェントが書き出した判定（[{kind, name, answer, sources}]）を、evaluate で読める形に取り込む。"""
    targets = {(t["kind"], t["name"]): t for t in json.loads(args.targets.read_text())}
    out = args.out_dir / "responses"
    out.mkdir(parents=True, exist_ok=True)
    ok = ng = 0
    for f in sorted(args.inputs):
        for item in json.loads(Path(f).read_text()):
            t = targets.get((item.get("kind"), item.get("name")))
            if t is None:
                logger.warning("対象にない: %s %s", item.get("kind"), item.get("name"))
                ng += 1
                continue
            parsed = parse_answer(json.dumps(item.get("answer", {}), ensure_ascii=False))
            good = parsed is not None and all(v is not None for v in parsed.values())
            ok += good
            ng += not good
            path = out / f"{t['kind']}__{re.sub(r'[^0-9A-Za-zぁ-んァ-ヶ一-龠ー]', '_', t['id'])}.json"
            path.write_text(json.dumps({"target": t, "model": args.model, "grounding": True, "parsed": parsed,
                                        "text": json.dumps(item.get("answer", {}), ensure_ascii=False),
                                        "sources": item.get("sources", [])}, ensure_ascii=False, indent=1))
    logger.info("取り込み: 読めた %d / 問題あり %d", ok, ng)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    p = argparse.ArgumentParser()
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--horse-json", type=Path, required=True)
    r.add_argument("--ped-json", type=Path, required=True)
    r.add_argument("--out-dir", type=Path, required=True)
    r.add_argument("--model", default="gemini-pro-latest")
    r.add_argument("--key-file", type=Path)
    r.add_argument("--workers", type=int, default=4)
    r.add_argument("--force", action="store_true", help="取得済みでも呼び出し直す")
    r.add_argument("--only", nargs="+", help="対象を名前で絞る（費用の計測や再取得に使う）")
    r.add_argument("--limit", type=int)
    r.add_argument("--no-grounding", action="store_true")
    r.add_argument("--dry-run", action="store_true")
    e = sub.add_parser("evaluate")
    e.add_argument("--out-dir", type=Path, required=True)
    e.add_argument("--scores", nargs="+", required=True, help="measure=<horse_json>,<ped_json>")
    im = sub.add_parser("import")
    im.add_argument("--targets", type=Path, required=True)
    im.add_argument("--out-dir", type=Path, required=True)
    im.add_argument("--model", default="claude（Web検索あり）")
    im.add_argument("inputs", nargs="+")
    c = sub.add_parser("cost")
    c.add_argument("--out-dir", type=Path, required=True)
    args = p.parse_args()
    {"run": cmd_run, "evaluate": cmd_evaluate, "cost": cmd_cost, "import": cmd_import}[args.cmd](args)


if __name__ == "__main__":
    main()
