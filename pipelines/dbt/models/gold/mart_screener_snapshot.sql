{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('gold/mart_screener_snapshot', 'dt') }}", "transaction": false}
    )
}}

with latest_prices as (
    select
        ticker,
        trade_date as as_of_date,
        close_price,
        daily_change_pct,
        volume,
        row_number() over (
            partition by ticker
            order by trade_date desc
        ) as rn
    from {{ ref('fct_daily_prices') }}
),

latest_features as (
    select
        f.*,
        fin.implied_shares,
        row_number() over (
            partition by f.ticker
            order by f.fiscal_year desc, f.fiscal_quarter desc, f.filing_date desc
        ) as rn
    from {{ ref('feat_distress_anomaly') }} f
    inner join {{ ref('fct_quarterly_financials') }} fin
        on fin.financial_key = f.feature_key
    left join latest_prices lp
        on lp.ticker = f.ticker
       and lp.rn = 1
    where lp.as_of_date is null or f.filing_date <= lp.as_of_date
),

trailing_divs as (
    select
        lp.ticker,
        coalesce(sum(coalesce(d.dividend_per_share, 0.0)), 0.0) as trailing_12m_dps
    from latest_prices lp
    left join {{ ref('fct_corporate_actions') }} d
        on d.ticker = lp.ticker
       and d.action_type = 'CASH_DIVIDEND'
       and coalesce(d.dividend_per_share, 0.0) > 0.0
       and d.cum_date <= lp.as_of_date
       and d.cum_date > lp.as_of_date - interval 365 day
    where lp.rn = 1
    group by lp.ticker
),

combined as (
    select
        dt.ticker,
        coalesce(lp.as_of_date, lf.filing_date, current_date) as as_of_date,
        lp.close_price,
        coalesce(lp.daily_change_pct, 0.0) as daily_change_pct,
        coalesce(lp.volume, 0) as volume,
        case
            when lp.close_price is not null and lf.implied_shares is not null
            then round(lp.close_price * lf.implied_shares, 2)
            else lf.market_cap_idr
        end as market_cap_idr,
        lf.ttm_eps,
        case
            when lp.close_price is not null and abs(coalesce(lf.ttm_eps, 0.0)) > 0.0001
            then greatest(-9999.0, least(9999.0, round(lp.close_price / lf.ttm_eps, 4)))
            else lf.per_ttm
        end as per_ttm,
        case
            when lp.close_price is not null and abs(coalesce(lf.book_value_per_share, 0.0)) > 0.0001
            then greatest(-9999.0, least(9999.0, round(lp.close_price / lf.book_value_per_share, 4)))
            else lf.pbv
        end as pbv,
        lf.roe_pct,
        lf.der,
        lf.rev_growth_yoy_pct,
        lf.net_inc_growth_yoy_pct,
        case
            when lp.close_price is not null and lp.close_price > 0.0
            then greatest(0.0, least(100.0, round((coalesce(td.trailing_12m_dps, 0.0) / lp.close_price) * 100.0, 4)))
            else coalesce(lf.dividend_yield_pct, 0.0)
        end as dividend_yield_pct,
        lf.altman_z_score,
        lf.beneish_m_score,
        lf.accruals_ratio,
        lf.short_term_debt_pressure,
        dt.is_fca_monitoring
    from {{ ref('dim_tickers') }} dt
    inner join latest_prices lp
        on lp.ticker = dt.ticker
       and lp.rn = 1
    left join latest_features lf
        on lf.ticker = dt.ticker
       and lf.rn = 1
    left join trailing_divs td
        on td.ticker = dt.ticker
    where dt.is_active = true
),

baseline_risk as (
    select
        c.*,
        greatest(
            0.01,
            least(
                0.99,
                round(
                    0.08
                    + case when c.is_fca_monitoring then 0.55 else 0.0 end
                    + case
                        when coalesce(c.altman_z_score, 3.0) < 1.81 then 0.25
                        when coalesce(c.altman_z_score, 3.0) < 2.60 then 0.15
                        else 0.0
                      end
                    + case when coalesce(c.beneish_m_score, -2.5) > -1.78 then 0.15 else 0.0 end
                    + case
                        when coalesce(c.short_term_debt_pressure, 0.0) >= 2.0 then 0.12
                        when coalesce(c.short_term_debt_pressure, 0.0) >= 1.0 then 0.06
                        else 0.0
                      end
                    + case when coalesce(c.accruals_ratio, 0.0) > 0.10 then 0.08 else 0.0 end,
                    5
                )
            )
        ) as distress_prob
    from combined c
)

select
    ticker,
    as_of_date,
    close_price,
    daily_change_pct,
    volume,
    market_cap_idr,
    ttm_eps,
    per_ttm,
    pbv,
    roe_pct,
    der,
    rev_growth_yoy_pct,
    net_inc_growth_yoy_pct,
    dividend_yield_pct,
    altman_z_score,
    beneish_m_score,
    distress_prob,
    case
        when distress_prob >= 0.65 then 'HIGH_RISK'
        when distress_prob >= 0.30 then 'WATCH'
        else 'SAFE'
    end as risk_tier,
    '[]' as shap_top3_en,
    '[]' as shap_top3_id,
    'rule-baseline-v0' as model_version,
    current_timestamp as updated_at
from baseline_risk
order by ticker
