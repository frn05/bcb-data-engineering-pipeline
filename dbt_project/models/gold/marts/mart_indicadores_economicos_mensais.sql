
with ipca as (
    select
        date_trunc('month', data)::date as mes,
        avg(valor) as ipca_mensal,
        max(data) as ultima_data_ipca,
        count(*) as qtd_registros_ipca
    from {{ ref('stg_bcb__ipca') }}
    group by 1
),

selic as (
    select
        date_trunc('month', data)::date as mes,
        avg(valor) as selic_media_mensal,
        max(data) as ultima_data_selic,
        count(*) as qtd_registros_selic
    from {{ ref('stg_bcb__selic') }}
    group by 1
),

dolar as (
    select
        date_trunc('month', data)::date as mes,
        avg(valor) as dolar_medio_mensal,
        max(data) as ultima_data_dolar,
        count(*) as qtd_registros_dolar
    from {{ ref('stg_bcb__dolar') }}
    group by 1
),

calendario as (
    select mes from ipca
    union
    select mes from selic
    union
    select mes from dolar
)

select
    c.mes,

    -- Indicadores econômicos
    i.ipca_mensal,
    s.selic_media_mensal,
    d.dolar_medio_mensal,

    -- Disponibilidade do IPCA
    i.ipca_mensal is not null as ipca_disponivel,

    -- Última data de atualização por indicador
    i.ultima_data_ipca,
    s.ultima_data_selic,
    d.ultima_data_dolar,

    -- Quantidade de observações por indicador
    coalesce(i.qtd_registros_ipca, 0) as qtd_registros_ipca,
    coalesce(s.qtd_registros_selic, 0) as qtd_registros_selic,
    coalesce(d.qtd_registros_dolar, 0) as qtd_registros_dolar,

    -- Situação da referência mensal
    case
        when c.mes = date_trunc('month', current_date)::date
            then 'MES_ATUAL'
        when i.ipca_mensal is null
            then 'SEM_IPCA'
        else 'DADOS_DISPONIVEIS'
    end as status_referencia

from calendario c
left join ipca i on c.mes = i.mes
left join selic s on c.mes = s.mes
left join dolar d on c.mes = d.mes

order by c.mes
