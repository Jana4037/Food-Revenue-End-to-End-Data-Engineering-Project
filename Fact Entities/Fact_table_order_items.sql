use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table gold.order_item_fact (
    order_item_fact_sk int autoincrement,
    order_item_id int,
    order_id int,
    customer_dim_key int,
    customer_address_dim_key int,
    restaurant_dim_key int,
    restaurant_location_dim_key int,
    menu_dim_key int,
    delivery_agent_dim_key int,
    order_date_dim_key int,
    quantity int,
    price float,
    subtotal float,
    delivery_status varchar,
    estimated_time varchar
);

merge into gold.order_item_fact as t
using (
    select 
        ois.order_item_id as order_item_id,
        ois.order_id_fk as order_id,
        c.customer_hk as customer_dim_key,
        ca.customer_address_hk as customer_address_dim_key,
        r.restaurant_hk as restaurant_dim_key, 
        rl.restaurant_location_key as restaurant_location_dim_key,
        m.menu_dim_hk as menu_dim_key,
        da.delivery_agent_hk as delivery_agent_dim_key,
        dd.date_dim_hk as order_date_dim_key,
        ois.quantity::number(2) as quantity,
        ois.price as price,
        ois.subtotal as subtotal,
        o.payment_method,
        d.delivery_status as delivery_status,
        d.estimated_time as estimated_time
    from 
        silver.order_item ois
    join 
        silver.orders o on ois.order_id_fk = o.order_id
    join 
        silver.delivery d on o.order_id = d.order_id_fk
    join 
        gold.customer_dimension c on o.customer_id_fk = c.customer_id
    join 
        gold.customer_address_dimension ca on c.customer_id = ca.customer_id_fk
    join 
        gold.restaurant_dimension r on o.restaurant_id_fk = r.restaurant_id
    join 
        gold.menu_dimension m on ois.menu_id_fk = m.menu_id
    join 
        gold.delivery_agent_dimension da on d.delivery_agent_id_fk = da.delivery_agent_id
    join 
        gold.restaurant_location_dimension rl on r.location_id_fk = rl.location_id
    join 
        gold.date_dimension dd on dd.calendar_date = date(o.order_date)
) as s
on t.order_item_id = s.order_item_id and t.order_id = s.order_id
when matched then
update set
    t.customer_dim_key = s.customer_dim_key,
    t.customer_address_dim_key = s.customer_address_dim_key,
    t.restaurant_dim_key = s.restaurant_dim_key,
    t.restaurant_location_dim_key = s.restaurant_location_dim_key,
    t.menu_dim_key = s.menu_dim_key,
    t.delivery_agent_dim_key = s.delivery_agent_dim_key,
    t.order_date_dim_key = s.order_date_dim_key,
    t.quantity = s.quantity,
    t.price = s.price,
    t.subtotal = s.subtotal,
    t.delivery_status = s.delivery_status,
    t.estimated_time = s.estimated_time
when not matched then
insert (
    order_item_id,
    order_id,
    customer_dim_key,
    customer_address_dim_key,
    restaurant_dim_key,
    restaurant_location_dim_key,
    menu_dim_key,
    delivery_agent_dim_key,
    order_date_dim_key,
    quantity,
    price,
    subtotal,
    delivery_status,
    estimated_time
)
values (
    s.order_item_id,
    s.order_id,
    s.customer_dim_key,
    s.customer_address_dim_key,
    s.restaurant_dim_key,
    s.restaurant_location_dim_key,
    s.menu_dim_key,
    s.delivery_agent_dim_key,
    s.order_date_dim_key,
    s.quantity,
    s.price,
    s.subtotal,
    s.delivery_status,
    s.estimated_time
);



select * from gold.order_item_fact;