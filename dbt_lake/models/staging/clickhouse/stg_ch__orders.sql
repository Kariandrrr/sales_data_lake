with source as (select *
                from {{ source('ch_raw', 'orders') }}),

     cleaned as (select order_id,
                        customer_id,
                        lower(trimBoth(order_status))                                          as order_status,
                        parseDateTimeBestEffortOrNull(toString(order_purchase_timestamp))      as ordered_at,
                        parseDateTimeBestEffortOrNull(toString(order_approved_at))             as approved_at,
                        parseDateTimeBestEffortOrNull(toString(order_delivered_carrier_date))  as handed_to_carrier_at,
                        parseDateTimeBestEffortOrNull(toString(order_delivered_customer_date)) as delivered_to_customer_at,
                        parseDateTimeBestEffortOrNull(toString(order_estimated_delivery_date)) as estimated_delivery_at,
                        _ingested_at
                 from source
                 where order_id is not null
                   and parseDateTimeBestEffortOrNull(toString(order_purchase_timestamp)) is not null),

     deduped as (select *
                 from cleaned
                 order by _ingested_at desc nulls last
    limit 1 by order_id)

select *
from deduped