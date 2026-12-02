with sales as (select *
               from {{ ref('int_sales_base') }}),

     delivered as (select order_id,
                          order_item_id,
                          product_id,
                          seller_id,
                          seller_state,
                          customer_id,
                          customer_unique_id,
                          order_status,
                          ordered_at,
                          delivered_to_customer_at as delivered_at,
                          estimated_delivery_at,
                          customer_city,
                          customer_state,
                          category_name,
                          category_name_en
                   from sales
                   where order_status = 'delivered'
                     and delivered_to_customer_at is not null)

select *
from delivered
