/* 出走単位の「出来」（Issue #474）
   出力: aptitude.entry_residual（1出走1行・平地・取消/除外/中止を除く）

   residual = 3着以内(0/1) − 発走前の期待値
   期待値 = 想定複勝オッズ base_place_odds の逆数を、レース内の合計が複勝の枠数（8頭以上=3, 7頭以下=2）になるよう正規化
   → 能力・人気の差を除き、条件による得意・不得意だけを残す
   ※ 想定オッズには血統の適性がすでに織り込まれているため、residual は「市場が見落としている適性」しか測れない。
     タイプ分けには、同じ馬の中で比べた出来（perf_idm / perf_pct を馬ごとに中心化）を使う

   perf_idm : レース後の IDM（JRDB。条件をまたいで比べられる走りの指数）
   perf_pct : 着順パーセンタイル（1着=1, 最下位=0）

   各軸の説明変数（符号は「+ = 右側が得意」の向き）
     x_growth   : 4歳以上=1 / 3歳以下=0           （+ = 古馬で伸びる）
     x_surface  : ダート=1 / 芝=0                  （+ = ダート向き）
     x_distance : 距離 / 400m                      （+ = 長い距離向き）
     x_agari    : agari_z（芝ダ×距離で標準化）      （+ = 上がりのかかるレース向き）
     x_lap      : lap_z（レースの後半3F − 前半3F）               （+ = 前傾＝ハイペース・消耗戦向き / − = 後傾＝スロー・上がり勝負向き）
     x_time     : time_z（全体時計）                （+ = 時計のかかるレース向き）
     x_slope    : 急坂=1 / ゆるい坂=0.3 / 平坦=0     （+ = 急坂向き。中山・阪神・中京が急坂、東京・福島はゆるい坂）
     x_left     : 左回り=1 / 右回り=0               （+ = 左回り向き）
     x_straight : 最後の直線の長さ / 100m           （+ = 直線の長いコース向き）
   補正用（適性の軸ではない。推定に入れるだけで、表示・クラスタリングには使わない）
     x_level    : 出走馬の発走前 IDM の平均 / 10    （レースのレベル。クラスを上がって強くなったことを、
                                                    ペース・上がりの向き不向きと取り違えないため）
*/
with rr as (
  select
    race_id, horse_id, finish_position, abnormal_code, nullif(idm, 0) as idm
  from `{project_id}`.raw.race_results
  where finish_position > 0
    and coalesce(abnormal_code, 0) = 0
  qualify row_number() over (partition by race_id, horse_id order by updated_at desc) = 1
)
, hr as (
  select race_id, horse_id, base_place_odds, nullif(idm, 0) as pre_idm
  from `{project_id}`.raw.horse_results
  qualify row_number() over (partition by race_id, horse_id order by updated_at desc) = 1
)
, e as (
  select
    p.race_id, p.race_date, p.category, p.course_type, p.distance, p.venue_code, p.inner_outer,
    rr.horse_id, rr.idm as perf_idm,
    safe_divide(count(*) over (partition by p.race_id) - rr.finish_position, count(*) over (partition by p.race_id) - 1) as perf_pct,
    ped.sire_name, ped.broodmare_sire_name, ped.sire_line_code, ped.broodmare_sire_line_code,
    date_diff(p.race_date, ped.birth_date, year) as horse_age,
    if(rr.finish_position <= 3, 1, 0) as top3,
    1 / nullif(hr.base_place_odds, 0) as inv_odds,
    count(*) over (partition by p.race_id) as n_runners,
    avg(hr.pre_idm) over (partition by p.race_id) as field_pre_idm,
    p.agari_z, p.lap_z, p.time_z, p.goal_slope_class, p.direction, p.straight_length_m
  from `{project_id}`.aptitude.race_profile p
  join rr using (race_id)
  left join hr using (race_id, horse_id)
  left join `{project_id}`.aptitude.horse_pedigree ped using (horse_id)
  where p.race_date <= '{end_date}'
    and not p.is_oonige  -- 大逃げのレースは、ラップの形が流れを表さないので推定から除外する
)
, e2 as (
  select
    *,
    least(0.95, greatest(0.01,
      safe_divide(inv_odds, sum(inv_odds) over (partition by race_id)) * if(n_runners >= 8, 3, 2)
    )) as expected
  from e
)
select
  race_id, race_date, category, course_type, distance, venue_code, inner_outer, horse_id,
  sire_name, broodmare_sire_name, sire_line_code, broodmare_sire_line_code, horse_age, n_runners,
  top3, expected, top3 - expected as residual, perf_idm, perf_pct,
  if(horse_age >= 4, 1.0, 0.0) as x_growth,
  if(course_type = 'dirt', 1.0, 0.0) as x_surface,
  distance / 400 as x_distance,
  agari_z as x_agari,
  lap_z as x_lap,
  time_z as x_time,
  case goal_slope_class when 'steep' then 1.0 when 'gentle' then 0.3 when 'flat' then 0.0 end as x_slope,
  case direction when 'left' then 1.0 when 'right' then 0.0 end as x_left,
  straight_length_m / 100 as x_straight,
  field_pre_idm / 10 as x_level
from e2
where inv_odds is not null
  and sire_name is not null
