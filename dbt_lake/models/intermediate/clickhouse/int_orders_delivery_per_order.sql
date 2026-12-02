with base as (select *
              from {{ ref('int_orders_delivery') }}),

     per_item as (select order_id,
                         delivered_at,
                         estimated_delivery_at,
                         greatest(dateDiff('day', estimated_delivery_at, delivered_at), 0) as late_days,
                         customer_state,
                         customer_city
                  from base),

     per_order as (select order_id,
                          max(delivered_at)          as delivered_at,
                          max(estimated_delivery_at) as estimated_delivery_at,
                          max(late_days)             as late_days,
                          max(customer_state)        as customer_state,
                          max(customer_city)         as customer_city
                   from per_item
                   group by order_id)

select *
from per_order
