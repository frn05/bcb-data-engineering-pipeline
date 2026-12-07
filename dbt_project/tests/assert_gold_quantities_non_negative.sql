select *
from {{ ref('mart_indicadores_economicos_mensais') }}
where qtd_registros_ipca < 0
   or qtd_registros_selic < 0
   or qtd_registros_dolar < 0