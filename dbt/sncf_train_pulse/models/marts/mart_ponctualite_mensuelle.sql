with base as (
    select * from {{ ref('stg_tgv_kpis') }}
),

final as (
    select
        annee,
        mois,
        date_mois,
        service,
        taux_retard_moyen,
        retard_moy_minutes,
        total_trains,
        total_retard_60min,

        -- Classement du pire mois par année et service
        rank() over (
            partition by annee, service
            order by taux_retard_moyen desc
        ) as rang_retard

    from base
)

select * from final