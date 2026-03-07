use database Resaurant_Pipeline;
use schema stage_schema;

create or replace table stage_schema.deliveryagent (
    deliveryagentid text,
    name text,
    phone text,
    vehicletype text,
    locationid text,
    status text,
    gender text,
    rating text,
    createddate text,
    modifieddate text,
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
);

create or replace stream stage_schema.deliveryagent_stream
on table stage_schema.deliveryagent
append_only = true;

copy into stage_schema.deliveryagent 
from (
    select
        t.$1::text as deliveryagentid,
        t.$2::text as name,
        t.$3::text as phone,
        t.$4::text as vehicletype,
        t.$5::text as locationid,
        t.$6::text as status,
        t.$7::text as gender,
        t.$8::text as rating,
        t.$9::text as createddate,
        t.$10::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/initial/delivery-agent t
)
file_format = (format_name = 'stage_schema.csv_file_format');

select * from deliveryagent;

//------silver layer------------//
create or replace table silver.delivery_agent (
    delivery_agent_sk int autoincrement primary key,
    delivery_agent_id int,
    name string ,
    phone string,
    vehicle_type string,
    location_id_fk int,
    status string,
    gender string,
    rating float,
    created_dt timestamp_ntz,
    modified_dt timestamp_ntz,
    _stg_file_name string,
    _stg_file_load_ts timestamp,
    _stg_file_md5 string,
    _copy_data_ts timestamp default current_timestamp
);


create or replace stream silver.delivery_agent_stream
on table silver.delivery_agent;

select * from silver.delivery_agent_stream;

merge into silver.delivery_agent as t
using stage_schema.deliveryagent_stream as s
on t.delivery_agent_id = s.deliveryagentid
when matched then
update set
    t.phone = s.phone,
    t.vehicle_type = s.vehicletype,
    t.location_id_fk = try_to_number(s.locationid),
    t.status = s.status,
    t.gender = s.gender,
    t.rating = try_cast(s.rating as float),
    t.created_dt = try_to_timestamp(s.createddate),
    t.modified_dt = try_to_timestamp(s.modifieddate),
    t._stg_file_name = s._stg_file_name,
    t._stg_file_load_ts = s._stg_file_load_ts,
    t._stg_file_md5 = s._stg_file_md5,
    t._copy_data_ts = s._copy_data_ts
when not matched then
insert (
    delivery_agent_id,
    name,
    phone,
    vehicle_type,
    location_id_fk,
    status,
    gender,
    rating,
    created_dt,
    modified_dt,
    _stg_file_name,
    _stg_file_load_ts,
    _stg_file_md5,
    _copy_data_ts
)
values (
    try_to_number(s.deliveryagentid),
    s.name,
    s.phone,
    s.vehicletype,
    try_to_number(s.locationid),
    s.status,
    s.gender,
    try_to_number(s.rating),
    try_to_timestamp(s.createddate),
    try_to_timestamp(s.modifieddate),
    s._stg_file_name,
    s._stg_file_load_ts,
    s._stg_file_md5,
    current_timestamp()
);

create or replace table gold.delivery_agent_dimension (
    delivery_agent_hk int primary key,
    delivery_agent_id int,
    name string,
    phone string,
    vehicle_type string,
    location_id_fk number,
    status string,
    gender string,
    rating float,
    eff_start_date timestamp default current_timestamp,
    eff_end_date timestamp,
    is_current boolean default true
);


merge into gold.delivery_agent_dimension as t
using silver.delivery_agent_stream as s
on
    t.delivery_agent_id = s.delivery_agent_id and
    t.name = s.name
when matched
    and s.metadata$action = 'DELETE'
    and s.metadata$isupdate = 'TRUE'
then
update set
    t.eff_end_date = current_timestamp,
    t.is_current = false

when not matched
    and s.metadata$action = 'INSERT'
then
insert (
    delivery_agent_hk,
    delivery_agent_id,
    name,
    phone,
    vehicle_type,
    location_id_fk,
    status,
    gender,
    rating,
    eff_start_date,
    eff_end_date,
    is_current
)
values (
    hash(sha1_hex(concat(
        s.delivery_agent_id, s.name))),
    s.delivery_agent_id,
    s.name,
    s.phone,
    s.vehicle_type,
    s.location_id_fk,
    s.status,
    s.gender,
    s.rating,
    current_timestamp,
    null,
    true
);

select * from  gold.delivery_agent_dimension;

copy into stage_schema.deliveryagent
from (
    select
        t.$1::text as deliveryagentid,
        t.$2::text as name,
        t.$3::text as phone,
        t.$4::text as vehicletype,
        t.$5::text as locationid,
        t.$6::text as status,
        t.$7::text as gender,
        t.$8::text as rating,
        t.$9::text as createddate,
        t.$10::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp as _copy_data_ts
    from @stage_schema.csv_stage/delta/delivery-agent/day-02-delivery-agent.csv t
)
file_format = (format_name = 'stage_schema.csv_file_format');