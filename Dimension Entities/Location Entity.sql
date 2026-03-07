create or replace database Resaurant_Pipeline;
use database Resaurant_Pipeline;

create schema if not exists stage_schema;
create schema if not exists silver;
create schema if not exists gold;

use schema stage_schema;

create file format if not exists stage_schema.csv_file_format
   type = 'csv',
   compression = 'auto',
   field_delimiter =',',
   record_delimiter = '\n',
   skip_header = 1,
   field_optionally_enclosed_by = '\042';

create stage stage_schema.csv_stage
  directory = (enable = true);

create or replace table location
( 
  locationid text,
  city text,
  state text,
  zipcode text,
  activeflag text,
  createdate text,
  modifieddate text,
  _stg_file_name text,
  _stg_file_load_ts timestamp,
  _stg_file_md5 text,
  _copy_data_ts timestamp default current_timestamp()
);

select * from location;

create or replace stream location_stream
on table location
append_only=true;

copy into location 
from(
select   
  $1::text as locationid,
  $2::text city,
  $3::text state,
  $4::text zipcode,
  $5::text activeflag,
  $6::text createdate,
  $7::text modifieddate,
  metadata$filename as _stg_file_name,
  metadata$file_last_modified as _stg_file_load_ts,
  metadata$file_content_key as _stg_file_md5,
  current_timestamp as _copy_data_ts
  from @stage_schema.csv_stage/initial/location
  )
  file_format = 'stage_schema.csv_file_format';


//----------silver schema----------

  use schema silver;

  create or replace table restaurant_location
( 
  locationid number not null unique,
  city string(100) not null,
  state string(100) not null,
  state_code string(2) not null,
  is_union_territory boolean not null default false,
  capital_city_flag boolean not null default false,
  city_tier string(6),
  zipcode string(10) not null,
  activeflag string(10) not null,
  created_ts timestamp_tz not null,
  modified_ts timestamp_tz,
  _stg_file_name string,
  _stg_file_load_ts timestamp_tz,
  _stg_file_md5 string,
  _copy_data_ts timestamp_tz default current_timestamp()
);

create or replace stream restaurant_location_stream
on table restaurant_location;

merge into restaurant_location as t
using
(
   select cast(locationid as number) as locationid,
   cast(city as string) as city,
   case 
   when cast(state as string)='Delhi' then 'New_Delhi'
   else state end as state,
   case 
        when state = 'Delhi' then 'DL'
        when state = 'Maharashtra' then 'MH'
        when state = 'Uttar Pradesh' then 'UP'
        when state = 'Gujarat' then 'GJ'
        when state = 'Rajasthan' then 'RJ'
        when state = 'Kerala' then 'KL'
        when state = 'Punjab' then 'PB'
        when state = 'Karnataka' then 'KA'
        when state = 'Madhya Pradesh' then 'MP'
        when state = 'Odisha' then 'OR'
        when state = 'Chandigarh' then 'CH'
        when state = 'West Bengal' then 'WB'
        when state = 'Sikkim' then 'SK'
        when state = 'Andhra Pradesh' then 'AP'
        when state = 'Assam' then 'AS'
        when state = 'Jammu and Kashmir' then 'JK'
        when state = 'Puducherry' then 'PY'
        when state = 'Uttarakhand' then 'UK'
        when state = 'Himachal Pradesh' then 'HP'
        when state = 'Tamil Nadu' then 'TN'
        when state = 'Goa' then 'GA'
        when state = 'Telangana' then 'TG'
        when state = 'Chhattisgarh' then 'CG'
        when state = 'Jharkhand' then 'JH'
        when state = 'Bihar' then 'BR'
    else null
    end as state_code,
    case 
        when State IN ('Delhi', 'Chandigarh', 'Puducherry', 'Jammu and Kashmir') THEN 'Y'
        else 'N'
        end as is_union_territory,
    case 
        when (State = 'Tamil Nadu' AND City = 'Chennai') THEN TRUE
        when (State = 'Delhi' AND City = 'New Delhi') THEN TRUE
        when (State = 'Maharashtra' AND City = 'Mumbai') THEN TRUE  
        else FALSE
        end as capital_city_flag,
    case 
            when City IN ('Mumbai', 'Delhi', 'Bengaluru', 'Hyderabad', 'Chennai', 'Kolkata', 'Pune', 'Ahmedabad') THEN 'Tier-1'
            when City IN ('Jaipur','Trichy','Madurai','Lucknow', 'Kanpur', 'Nagpur', 'Indore', 'Bhopal', 'Patna', 'Vadodara', 'Coimbatore', 'Ludhiana', 'Agra', 'Nashik', 'Ranchi', 'Meerut', 'Raipur', 'Guwahati', 'Chandigarh') THEN 'Tier-2'
            else 'Tier-3'
        end as city_tier,
     cast (zipcode as string) as zipcode ,
     cast (activeflag as string) as activeflag,
     to_timestamp_tz(createdate, 'YYYY-MM-DD HH24:MI:SS') AS created_ts,
     to_timestamp_tz(modifieddate, 'YYYY-MM-DD HH24:MI:SS') AS modified_ts,
     _stg_file_name,
     _stg_file_load_ts,
     _stg_file_md5,
    current_timestamp() AS _copy_data_ts

from stage_schema.location) as s
on s.locationid = t.locationid
when matched and (
  t.city != s.city or t.state != s.state or t.state_code!=s.state_code or
  t.is_union_territory != s.is_union_territory or t.capital_city_flag != s.capital_city_flag or
  t.city_tier != s.city_tier or t.zipcode != s.zipcode or t.activeflag != s.activeflag or
  t.modified_ts != s.modified_ts
)
then
update set 
   t.city = s.city,t.state = s.state,t.state_code = s.state_code,t.is_union_territory = s.is_union_territory,
   t.capital_city_flag = s.capital_city_flag,t.city_tier = s.city_tier,t.zipcode = s.zipcode,t.activeflag = s.activeflag,
   t.modified_ts = s.modified_ts,t._stg_file_name = s._stg_file_name,t._stg_file_load_ts = s._stg_file_load_ts, 
   t._stg_file_md5 = s._stg_file_md5,t._copy_data_ts = s._copy_data_ts
when not matched then
   insert(locationid,city,state,state_code,is_union_territory,capital_city_flag,city_tier,zipcode,
    activeflag,created_ts,modified_ts,_stg_file_name,_stg_file_load_ts,_stg_file_md5,_copy_data_ts
    )
    values (
        s.locationid,s.city,s.state,s.state_code,s.is_union_territory,s.capital_city_flag,
        s.city_tier,s.zipcode,s.activeflag,s.created_ts,s.modified_ts,s._stg_file_name,s._stg_file_load_ts,
       s._stg_file_md5,s._copy_data_ts
    );

  select * from restaurant_location;
  select * from restaurant_location_stream;

//----------------Gold schema-----------------------//

create or replace table gold.restaurant_location_dimension (
    restaurant_location_key NUMBER primary key,                    
    location_id number not null,                
    city varchar(20) not null,                    
    state varchar(20) not null,                      
    state_code varchar(2) not null,                  
    is_union_territory boolean not null default false,  
    capital_city_flag boolean not null default false,   
    city_tier varchar(6),               
    zip_code varchar(10) not null,           
    active_flag varchar(10) not null,         
    eff_start_dt timestamp_tz not null,     
    eff_end_dt timestamp_tz,                    
    current_flag boolean not null default true  
);


merge into gold.restaurant_location_dimension as t
using silver.restaurant_location_stream as s
on t.location_id = s.locationid and
   t.active_flag = s.activeflag
when matched and s.metadata$action = 'DELETE' and s.metadata$isupdate = 'TRUE' then
update set 
    t.eff_end_dt = current_timestamp(),
    t.current_flag = false
when not matched and s.metadata$action = 'INSERT'
then 
insert (
        restaurant_location_key,location_id,city,state,state_code,is_union_territory,capital_city_flag,
        city_tier,zip_code,
        active_flag,eff_start_dt,eff_end_dt, current_flag
    )
    VALUES (
        hash(SHA1_hex(CONCAT(s.city, s.state, s.state_code, s.zipcode))),
        s.locationid,s.city,s.state,s.state_code,
        s.is_union_territory,
        s.capital_city_flag,
        s.city_tier,
        s.zipcode,
        s.activeflag,
        CURRENT_TIMESTAMP(),NULL,TRUE
    );


  select * from gold.restaurant_location_dimension order by city asc ,current_flag desc;


  //-----------part 2-----------

// Now lets load delta table
copy into stage_schema.location 
from(
select   
  $1::text as locationid,
  $2::text city,
  $3::text state,
  $4::text zipcode,
  $5::text activeflag,
  $6::text createdate,
  $7::text modifieddate,
  metadata$filename as _stg_file_name,
  metadata$file_last_modified as _stg_file_load_ts,
  metadata$file_content_key as _stg_file_md5,
  current_timestamp as _copy_data_ts
  from @stage_schema.csv_stage/delta/location/delta-day02-2rows-update.csv
  )
  file_format = 'stage_schema.csv_file_format';

  select * from stage_schema.location ;
 select * from stage_schema.location_stream;