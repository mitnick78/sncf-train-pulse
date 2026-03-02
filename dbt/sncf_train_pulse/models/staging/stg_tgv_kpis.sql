with source as (
    select * from {{ source('sncf', 'kpis_tgv') }}
),

renamed as (
    select
        annee,
        mois,
        service,
        taux_retard_moyen,
        retard_moy_minutes,
        total_trains,
        total_retard_60min,
        pct_cause_externe,
        pct_cause_infra,
        pct_cause_trafic,
        pct_cause_materiel,
        make_date(annee::int, mois::int, 1) as date_mois
    from source
)

select * from renamed