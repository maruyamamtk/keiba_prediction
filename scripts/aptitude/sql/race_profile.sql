/* レース単位の属性と展開指標（Issue #473）
   出力: aptitude.race_profile（1レース1行・平地のみ・新潟直線1000mは除外）

   - category: 既存 distance_band に揃えた6カテゴリ
   - コース属性: aptitude.course_master（config/course_master.csv）を venue × 芝ダ × 内外 で結合
   - inner_outer: BAA から抽出（aptitude.race_inner_outer）。欠損は 競馬場×芝ダ×距離 の最頻値で補完
   - pace_z : 同じ「競馬場×芝ダ×距離×馬場状態グループ」の中で標準化（件数不足なら馬場状態を外す）
              (+) = ハイペース（先頭の前半3Fが速い）
   - class_band: 新馬・未勝利 / 条件戦（Listed を含む）/ OP・重賞
   - agari_z: 上位3頭の上がり3Fを「芝ダ×距離×クラス帯」の中で標準化（競馬場をまたぐ）。(+) = 上がりがかかった
   - lap_z  : ラップの形（レースの後半3F − 前半3F）を「競馬場×芝ダ×距離×クラス帯」で標準化。大逃げのレースは NULL
              前半3F = 先頭馬の前半3F / 後半3F = 勝ち時計 − 残り600m地点を先頭で通過した時刻（走破タイム − 上がり3F の最小）
   - is_oonige: 前半3F地点か残り600m地点で、1番手と2番手の差が1.0秒以上。entry_residual で除外する
              (+) = 前傾（ハイペース・消耗戦） / (−) = 後傾（スロー・上がり勝負）
   - time_z : 勝ち時計を「芝ダ×距離×クラス帯」で標準化（競馬場をまたぐ。馬場状態でも分けない）。(+) = 時計がかかった
   ※ 3つとも、クラス帯の中でレースが30未満のときはクラス帯を外して標準化する
   ⚠ pace_z / agari_z はレース後に確定する値。過去走の集計にだけ使うこと（当該レースの特徴量には使わない）
   ⚠ 標準化の平均・標準偏差は全期間で計算している（分析用）。TE で使う段階で as-of にするか判断する
*/
with ri as (
  select
    r.race_id, r.race_date, r.venue_code, r.venue_name, r.course_type, r.distance, r.direction,
    r.track_condition, r.race_class, r.age_condition, r.num_horses,
    io.inner_outer as inner_outer_raw
  from `{project_id}`.raw.race_info r
  left join `{project_id}`.aptitude.race_inner_outer io using (race_id)
  where r.course_type in ('turf', 'dirt')
    and r.venue_code between '01' and '10'
    and not (r.venue_code = '04' and r.distance = 1000 and r.direction = 'straight')
  qualify row_number() over (partition by r.race_id order by r.updated_at desc) = 1
)
, io_mode as (
  select venue_code, course_type, distance, inner_outer_raw as inner_outer_mode
  from ri
  where inner_outer_raw in ('inner', 'outer')
  group by 1, 2, 3, 4
  qualify row_number() over (partition by venue_code, course_type, distance order by count(*) desc) = 1
)
, rr as (
  -- track_condition は race_info では未設定のことがあるため、SEC 側の値を優先する
  select
    race_id,
    any_value(track_condition) as track_condition_sec,
    any_value(race_pace) as race_pace,
    any_value(race_pace_index) as race_pace_index,
    min(if(front_3f_time > 20, front_3f_time, null)) as leader_front_3f,
    avg(if(finish_position between 1 and 3 and last_3f_time > 20, last_3f_time, null)) as top3_last_3f,
    -- 勝ち時計（finish_time は「分秒」を詰めた形式: 156.2 = 1分56秒2）と勝ち馬の上がり3F
    min(if(finish_position = 1 and finish_time > 0, finish_time - 40 * floor(finish_time / 100), null)) as win_time,
    min(if(finish_position = 1 and last_3f_time > 20, last_3f_time, null)) as winner_last_3f,
    -- 前半3F地点の1番手・2番手（各馬の前半3Fの小さい順）
    array_agg(if(front_3f_time > 20, front_3f_time, null) ignore nulls order by front_3f_time limit 2) as front_3f_top2,
    -- 残り600m地点の通過時刻（走破タイム − 自身の上がり3F）の1番手・2番手
    array_agg(if(finish_time > 0 and last_3f_time > 20, finish_time - 40 * floor(finish_time / 100) - last_3f_time, null)
              ignore nulls order by finish_time - 40 * floor(finish_time / 100) - last_3f_time limit 2) as pass_600_top2
  from `{project_id}`.raw.race_results
  group by race_id
)
, base as (
  select
    ri.* except (track_condition, inner_outer_raw),
    coalesce(rr.track_condition_sec, ri.track_condition) as track_condition,
    case
      when coalesce(rr.track_condition_sec, ri.track_condition) like '%不良%' then 'bad'
      when coalesce(rr.track_condition_sec, ri.track_condition) like '%稍重%' then 'slightly_heavy'
      when coalesce(rr.track_condition_sec, ri.track_condition) like '%重%' then 'heavy'
      when coalesce(rr.track_condition_sec, ri.track_condition) like '%良%' then 'good'
    end as track_cond_group,
    case
      when ri.inner_outer_raw in ('inner', 'outer') then ri.inner_outer_raw
      when ri.inner_outer_raw = 'other' and ri.venue_code = '04' then 'inner'
      else coalesce(m.inner_outer_mode, 'inner')
    end as inner_outer,
    ri.inner_outer_raw is null as inner_outer_imputed,
    -- クラス帯（上がり・ラップの形・全体時計の標準化に使う）。Listed は実データでは条件特別戦なので条件戦に入れる（#470）
    case
      when ri.race_class in ('A1', 'A3') then 'maiden'
      when ri.race_class in ('Open', 'G1', 'G2', 'G3') then 'open'
      else 'conditions'
    end as class_band,
    case
      when ri.course_type = 'turf' and ri.distance < 1400 then 'turf_sprint'
      when ri.course_type = 'turf' and ri.distance < 1800 then 'turf_mile'
      when ri.course_type = 'turf' and ri.distance < 2200 then 'turf_intermediate'
      when ri.course_type = 'turf' then 'turf_long'
      when ri.course_type = 'dirt' and ri.distance < 1400 then 'dirt_sprint'
      else 'dirt_middle_long'
    end as category,
    rr.race_pace, rr.race_pace_index, rr.leader_front_3f, rr.top3_last_3f, rr.win_time, rr.winner_last_3f,
    -- レースの前半3F（先頭馬の前半3F）と後半3F（勝ち時計 − 残り600m地点を先頭で通過した時刻）
    rr.front_3f_top2[safe_offset(0)] as race_front_3f,
    rr.win_time - rr.pass_600_top2[safe_offset(0)] as race_last_3f,
    -- ラップの形: 後半3F − 前半3F（秒）。+ = 後半が遅い（前傾）/ − = 後半が速い（後傾）
    (rr.win_time - rr.pass_600_top2[safe_offset(0)]) - rr.front_3f_top2[safe_offset(0)] as lap_balance,
    -- 大逃げ: 前半3F地点か残り600m地点で、1番手と2番手の差が1.0秒（約6馬身）以上。
    -- レースの前後半3Fが逃げ馬1頭で決まり、レース全体の流れを表さないので、推定から除外する
    coalesce(rr.front_3f_top2[safe_offset(1)] - rr.front_3f_top2[safe_offset(0)] >= 1.0, false)
      or coalesce(rr.pass_600_top2[safe_offset(1)] - rr.pass_600_top2[safe_offset(0)] >= 1.0, false) as is_oonige
  from ri
  left join io_mode m using (venue_code, course_type, distance)
  left join rr using (race_id)
)
, joined as (
  select
    b.*,
    cm.straight_length_m, cm.circumference_m, cm.elevation_diff_m,
    cm.goal_slope_height_m, cm.goal_slope_class, cm.course_size,
    if(b.is_oonige, null, b.lap_balance) as lap_clean
  from base b
  left join `{project_id}`.aptitude.course_master cm
    on b.venue_code = cm.venue_code and b.course_type = cm.course_type and b.inner_outer = cm.inner_outer
)
select
  *,
  -- ペース（参考・旧定義）: 先頭馬の前半3F。競馬場×芝ダ×距離×馬場状態で標準化（件数不足なら馬場状態を外す）
  case
    when count(leader_front_3f) over w >= 30
      then -safe_divide(leader_front_3f - avg(leader_front_3f) over w, stddev(leader_front_3f) over w)
    when count(leader_front_3f) over w_course >= 30
      then -safe_divide(leader_front_3f - avg(leader_front_3f) over w_course, stddev(leader_front_3f) over w_course)
  end as pace_z,
  -- 以下3つは「クラス帯」の中で標準化する（重賞ほど上がりも時計も速く、クラスの差が適性に混ざるため）。
  -- その組み合わせのレースが30未満なら、クラス帯を外した基準で標準化する
  -- 上がり: 上位3頭の上がり3Fを、芝ダ×距離×クラス帯で標準化（競馬場をまたぐ）。+ = 上がりがかかった
  case
    when count(top3_last_3f) over w_surface_c >= 30
      then safe_divide(top3_last_3f - avg(top3_last_3f) over w_surface_c, stddev(top3_last_3f) over w_surface_c)
    when count(top3_last_3f) over w_surface >= 30
      then safe_divide(top3_last_3f - avg(top3_last_3f) over w_surface, stddev(top3_last_3f) over w_surface)
  end as agari_z,
  -- ラップの形: 「後半3F − 前半3F」を競馬場×芝ダ×距離×クラス帯で標準化。+ = 前傾（ハイペース・消耗戦）。大逃げのレースは対象外
  case
    when count(lap_clean) over w_course_c >= 30
      then safe_divide(lap_clean - avg(lap_clean) over w_course_c, stddev(lap_clean) over w_course_c)
    when count(lap_clean) over w_course >= 30
      then safe_divide(lap_clean - avg(lap_clean) over w_course, stddev(lap_clean) over w_course)
  end as lap_z,
  -- 全体時計: 勝ち時計を芝ダ×距離×クラス帯で標準化（競馬場をまたぐ。馬場状態では分けない）。+ = 時計がかかった
  case
    when count(win_time) over w_surface_c >= 30
      then safe_divide(win_time - avg(win_time) over w_surface_c, stddev(win_time) over w_surface_c)
    when count(win_time) over w_surface >= 30
      then safe_divide(win_time - avg(win_time) over w_surface, stddev(win_time) over w_surface)
  end as time_z
from joined
window
  w as (partition by venue_code, course_type, distance, track_cond_group),
  w_course as (partition by venue_code, course_type, distance),
  w_surface as (partition by course_type, distance),
  w_course_c as (partition by venue_code, course_type, distance, class_band),
  w_surface_c as (partition by course_type, distance, class_band)
