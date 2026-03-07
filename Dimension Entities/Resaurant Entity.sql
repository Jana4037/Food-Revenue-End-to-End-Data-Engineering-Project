use database Resaurant_Pipeline;
use schema stage_schema;

create stage stage_schema.csv_stage
  directory = (enable = true);

create or replace table stage_schema.restaurant (
    restaurantid text,      
    name text ,                                         
    cuisinetype text,                                    
    pricing_for_2 text,                                 
    restaurant_phone text,                            
    operatinghours text,                               
    locationid text ,                               
    activeflag text ,                             
    openstatus text ,                            
    locality text,                                
    restaurant_address text,                           
    latitude text,                                   
    longitude text,                                
    createddate text,                                 
    modifieddate text,    
    _stg_file_name text,
    _stg_file_load_ts timestamp,
    _stg_file_md5 text,
    _copy_data_ts timestamp default current_timestamp
);
create or replace stream stage_schema.restaurant_stream
on table stage_schema.restaurant
append_only = true;

copy into stage_schema.restaurant
from (
    select 
        t.$1::text as restaurantid,   
        t.$2::text as name,
        t.$3::text as cuisinetype,
        t.$4::text as pricing_for_2,
        t.$5::text as restaurant_phone,
        t.$6::text as operatinghours,
        t.$7::text as locationid,
        t.$8::text as activeflag,
        t.$9::text as openstatus,
        t.$10::text as locality,
        t.$11::text as restaurant_address,
        t.$12::text as latitude,
        t.$13::text as longitude,
        t.$14::text as createddate,
        t.$15::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp() as _copy_data_ts
     from @stage_schema.csv_stage/initial/restaurant/restaurant-delhi+NCR.csv t
)
file_format = (format_name = 'stage_schema.csv_file_format')
on_error = abort_statement;

select * from stage_schema.restaurant;
select * from stage_schema.restaurant_stream;

//-------------------silver layer------------------------//

create or replace table silver.restaurant (
    restaurant_sk int autoincrement primary key,              
    restaurant_id int unique,                                     
    name string not null,                               
    cuisine_type string,                                    
    pricing_for_two float,                            
    restaurant_phone string(15),                        
    operating_hours string(30),                              
    location_id_fk int,                                   
    active_flag string(5),                              
    open_status string(10),                               
    locality string,                               
    restaurant_address string,                                 
    latitude float,                           
    longitude float,                                 
    created_dt timestamp_tz,                          
    modified_dt timestamp_tz,                               
    _stg_file_name string,                                 
    _stg_file_load_ts timestamp_ntz,                    
    _stg_file_md5 string,                                     
    _copy_data_ts timestamp_ntz default current_timestamp   
);

create or replace stream silver.restaurant_stream
on table silver.restaurant;

merge into silver.restaurant as t
using (
    select 
        try_cast(restaurantid as int) as restaurant_id,
        try_cast(name as string) as name,
        try_cast(cuisinetype as string) as cuisine_type,
        try_cast(pricing_for_2 as float) as pricing_for_two,
        try_cast(restaurant_phone as string) as restaurant_phone,
        try_cast(operatinghours as string) as operating_hours,
        try_cast(locationid as number) as location_id_fk,
        try_cast(activeflag as string) as active_flag,
        try_cast(openstatus as string) as open_status,
        try_cast(locality as string) as locality,
        try_cast(restaurant_address as string) as restaurant_address,
        try_cast(latitude as float) as latitude,
        try_cast(longitude as float) as longitude,
        try_to_timestamp_ntz(createddate, 'YYYY-MM-DD HH24:MI:SS') as created_dt,
        try_to_timestamp_ntz(modifieddate, 'YYYY-MM-DD HH24:MI:SS') as modified_dt,
        _stg_file_name,
        _stg_file_load_ts,
        _stg_file_md5
    FROM 
        stage_schema.restaurant_stream
) AS s
ON s.restaurant_id = t.restaurant_id
when matched then 
    update set 
        t.name = s.name,t.cuisine_type = s.cuisine_type,t.pricing_for_two = s.pricing_for_two,
        t.restaurant_phone = s.restaurant_phone,t.operating_hours = s.operating_hours,t.location_id_fk = s.location_id_fk,
        t.active_flag = s.active_flag,t.open_status = s.open_status,t.locality = s.locality,
        t.restaurant_address = s.restaurant_address,t.latitude = s.latitude,t.longitude = s.longitude,
        t.created_dt = s.created_dt,t.modified_dt = s.modified_dt,t._stg_file_name = s._stg_file_name,
        t._stg_file_load_ts = s._stg_file_load_ts,t._stg_file_md5 = s._stg_file_md5
when not matched then 
    insert (
        restaurant_id,name,cuisine_type,pricing_for_two,restaurant_phone,operating_hours,
        location_id_fk,active_flag,open_status,locality,restaurant_address,latitude,
        longitude,created_dt,modified_dt,_stg_file_name,_stg_file_load_ts,_stg_file_md5
    )
    values (
        s.restaurant_id,s.name,s.cuisine_type,s.pricing_for_two,s.restaurant_phone,s.operating_hours,s.location_id_fk,
        s.active_flag,s.open_status,s.locality,s.restaurant_address,s.latitude,s.longitude,
        s.created_dt,s.modified_dt,s._stg_file_name,s._stg_file_load_ts,s._stg_file_md5
    );


select * from silver.restaurant;
select * from silver.restaurant_stream;


//-------------------gold ------------------------//

create or replace table gold.restaurant_dimension (
    restaurant_hk number primary key,                   
    restaurant_id int,         
    name string,             
    cuisine_types string,                
    pricing_for_two float,       
    resaurant_phone number,
    operating_hours string,        
    location_id_fk number,          
    active_flag string,            
    open_status string,            
    locality string,                   
    resaurant_address string,             
    latitude float,          
    longitude float,                                      
    eff_start_date  timestamp_tz,                               
    eff_end_date timestamp_tz,                                  
    is_current boolean                  
);

merge into gold.restaurant_dimension as t
using silver.restaurant_stream as s
on t.restaurant_id = s.restaurant_id and
   t.active_flag = s.active_flag
when matched and s.metadata$action = 'DELETE' and s.metadata$isupdate = 'TRUE' then
update set 
    t.eff_end_date = current_timestamp(),
    t.is_current = false
when not matched and s.metadata$action = 'INSERT' then
insert (
 restaurant_hk, restaurant_id, name ,cuisine_types, pricing_for_two,resaurant_phone,operating_hours,location_id_fk ,active_flag,      open_status,locality,resaurant_address,latitude,longitude, eff_start_date,eff_end_date,is_current   
)
values(
 hash(sha1_hex(concat(s.restaurant_id, s.name ,s.cuisine_type))), 
 s.restaurant_id,s.name,s.cuisine_type, s.pricing_for_two,s.restaurant_phone,s.operating_hours,s.location_id_fk ,s.active_flag, s.open_status,s.locality,s.restaurant_address,s.latitude,s.longitude, current_timestamp,NULL,true  
);

select * FROM gold.restaurant_dimension;

list @stage_schema.csv_stage/delta/restaurant;

copy into stage_schema.restaurant
from (
    select 
        t.$1::text as restaurantid, 
        t.$2::text as name,
        t.$3::text as cuisinetype,
        t.$4::text as pricing_for_2,
        t.$5::text as restaurant_phone,
        t.$6::text as operatinghours,
        t.$7::text as locationid,
        t.$8::text as activeflag,
        t.$9::text as openstatus,
        t.$10::text as locality,
        t.$11::text as restaurant_address,
        t.$12::text as latitude,
        t.$13::text as longitude,
        t.$14::text as createddate,
        t.$15::text as modifieddate,
        metadata$filename as _stg_file_name,
        metadata$file_last_modified as _stg_file_load_ts,
        metadata$file_content_key as _stg_file_md5,
        current_timestamp() as _copy_data_ts
     from @stage_schema.csv_stage/delta/restaurant/day-02-upsert-restaurant-delhi+NCR.csv t
)
file_format = (format_name = 'stage_schema.csv_file_format');

create or replace table restaurant_1 like restaurant;
select * from stage_schema.restaurant;
insert into stage_schema.restaurant(select * from restaurant_1);
select * from stage_schema.restaurant_stream;