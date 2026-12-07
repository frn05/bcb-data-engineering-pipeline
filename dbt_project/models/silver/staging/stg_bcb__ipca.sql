
select
    strptime(data, '%d/%m/%Y')::date as data,

    try_cast(valor as decimal(18, 6)) as valor,

    cast(codigo_serie as integer) as codigo_serie,

    cast(indicador as varchar) as indicador

from {{ source('bcb_bronze', 'ipca') }}
