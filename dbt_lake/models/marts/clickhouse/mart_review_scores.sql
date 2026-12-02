{{ config(
    materialized='table',
    order_by='(delay_bucket)'
) }}

with base as (select d.order_id,
                     d.late_days,
                     argMax(r.review_score, r.created_at) as review_score
              from {{ ref('int_orders_delivery_per_order') }} d
                       inner join {{ ref('stg_ch__order_reviews') }} r on d.order_id = r.order_id
              group by d.order_id, d.late_days),

     bucketed as (select review_score,
                         multiIf(late_days is null, 'unknown',
                                 late_days = 0, '0',
                                 late_days <= 3, '1-3',
                                 late_days <= 7, '4-7',
                                 '8+') as delay_bucket
                  from base),

     aggregated as (select delay_bucket,
                           avg(review_score)                    as avg_review_score,
                           countIf(review_score <= 2) / count() as share_low_scores,
                           count()                              as review_count
                    from bucketed
                    group by delay_bucket)

select delay_bucket,
       avg_review_score,
       share_low_scores,
       review_count,
       review_count / sum(review_count) over () as bucket_share, rank() over (order by avg_review_score asc) as score_rank
from aggregated
