use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table stage_schema.delivery (
    deliveryid text,
    orderid text,
    deliveryagentid text,
    deliverystatus text,
    estimatedtime text,
    addressid text,
    deliverydate text,
    createddate text,
    modifieddate text,
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream stage_schema.delivery_stream 
on table stage_schema.delivery
append_only = true;

copy into stage_schema.delivery
from (
    select 
        t.$1::text as deliveryid,
        t.$2::text as orderid,
        t.$3::text as deliveryagentid,
        t.$4::text as deliverystatus,
        t.$5::text as estimatedtime,
        t.$6::text as addressid,
        t.$7::text as deliverydate,
        t.$8::text as createddate,
        t.$9::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/initial/delivery/delivery-initial-load.csv t
)
file_format = (format_name = 'stage_schema.csv_file_format');

//----------silver ------------------//

create or replace table silver.delivery (
    delivery_sk int autoincrement primary key,
    delivery_id int,
    order_id_fk int,
    delivery_agent_id_fk int,
    delivery_status string,
    estimated_time string,
    customer_address_id_fk int,
    delivery_date timestamp,
    created_date timestamp,
    modified_date timestamp,
    _stg_file_name string,
    _stg_file_load_ts timestamp,
    _stg_file_md5 string,
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream silver.delivery_stream 
on table silver.delivery;

merge into silver.delivery as t
using stage_schema.delivery as s
on try_to_number(s.deliveryid) = t.delivery_id and t.order_id_fk = try_to_number(s.orderid)
when matched then 
update set 
        delivery_status = s.deliverystatus,
        estimated_time = s.estimatedtime,
        customer_address_id_fk = try_to_number(s.addressid),
        delivery_date = try_to_timestamp(s.deliverydate),
        created_date = try_to_timestamp(s.createddate),
        modified_date = try_to_timestamp(s.modifieddate),
        _stg_file_name = s._stg_file_name,
        _stg_file_load_ts = s._stg_file_load_ts,
        _stg_file_md5 = s._stg_file_md5,
        _copy_data_ts = s._copy_data_ts
when not matched then
insert
   (delivery_id,
        order_id_fk,
        delivery_agent_id_fk,
        delivery_status,
        estimated_time,
        customer_address_id_fk,
        delivery_date,
        created_date,
        modified_date,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5,
        _copy_data_ts)
        values
        (
        try_to_number(s.deliveryid),
        try_to_number(s.orderid),
        try_to_number(s.deliveryagentid),
        s.deliverystatus,
        s.estimatedtime,
        try_to_number(s.addressid),
        try_to_timestamp(s.deliverydate),
        try_to_timestamp(s.createddate),
        try_to_timestamp(s.modifieddate),
        s._stg_file_name,
        s._stg_file_load_ts,
        s._stg_file_md5,
        s._copy_data_ts
    );

    select * from silver.delivery;

    copy into stage_schema.delivery
from (
    select 
        t.$1::text as deliveryid,
        t.$2::text as orderid,
        t.$3::text as deliveryagentid,
        t.$4::text as deliverystatus,
        t.$5::text as estimatedtime,
        t.$6::text as addressid,
        t.$7::text as deliverydate,
        t.$8::text as createddate,
        t.$9::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/delta/delivery/ t
)
;
select * from  silver.delivery;