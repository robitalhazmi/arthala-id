{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('gold/feat_distress_anomaly', 'fiscal_year') }}", "transaction": false}
    )
}}

with fin as (
    select * from {{ ref('fct_quarterly_financials') }}
),

tickers as (
    select
        ticker,
        sector,
        sub_sector,
        listing_board,
        is_fca_monitoring,
        is_banking_sector
    from {{ ref('dim_tickers') }}
),

pit_prices as (
    select
        f.financial_key,
        p.trade_date as price_trade_date,
        p.close_price as close_price_at_filing,
        row_number() over (
            partition by f.financial_key
            order by p.trade_date desc
        ) as rn
    from fin f
    inner join {{ ref('fct_daily_prices') }} p
        on p.ticker = f.ticker
       and p.trade_date <= f.filing_date
),

yoy_prev as (
    select
        curr.financial_key,
        prev.filing_date as prior_year_filing_date,
        prev.revenue_idr as prev_revenue_idr,
        prev.net_income_idr as prev_net_income_idr,
        prev.ebit_idr as prev_ebit_idr,
        prev.total_assets_idr as prev_total_assets_idr,
        prev.total_liabilities_idr as prev_total_liabilities_idr,
        prev.cash_and_equivalents_idr as prev_cash_idr,
        prev.working_capital_idr as prev_working_capital_idr,
        row_number() over (
            partition by curr.financial_key
            order by prev.filing_date desc
        ) as rn
    from fin curr
    inner join fin prev
        on prev.ticker = curr.ticker
       and prev.fiscal_year = curr.fiscal_year - 1
       and prev.fiscal_quarter = curr.fiscal_quarter
       and prev.filing_date <= curr.filing_date
),

-- Leak-free audited prior full-year (Q4) fallback for YoY revenue & net-income growth when
-- free-tier feeds omit the 5th-back quarter (e.g. 2025-Q3). Kept separate from `yoy_prev` so
-- Beneish M-Score indices are never distorted by comparing YTD flows against 12M FY flows.
prior_fy as (
    select
        curr.financial_key,
        prev.filing_date as prior_fy_filing_date,
        prev.revenue_idr as prior_fy_revenue_idr,
        prev.net_income_idr as prior_fy_net_income_idr,
        row_number() over (
            partition by curr.financial_key
            order by prev.filing_date desc
        ) as rn
    from fin curr
    inner join fin prev
        on prev.ticker = curr.ticker
       and prev.fiscal_year = curr.fiscal_year - 1
       and prev.fiscal_quarter = 4
       and prev.filing_date <= curr.filing_date
),

pit_dividends as (
    select
        f.financial_key,
        coalesce(
            sum(
                case
                    when d.cum_date > f.filing_date - interval 365 day
                    then coalesce(d.dividend_per_share, 0.0)
                    else 0.0
                end
            ),
            0.0
        ) as trailing_12m_dps,
        cast(
            least(
                3,
                count(
                    distinct case
                        when d.cum_date > f.filing_date - interval 1096 day
                        then d.year
                        else null
                    end
                )
            ) as integer
        ) as dividend_streak_3y
    from fin f
    left join {{ ref('fct_corporate_actions') }} d
        on d.ticker = f.ticker
       and d.action_type = 'CASH_DIVIDEND'
       and coalesce(d.dividend_per_share, 0.0) > 0.0
       and d.cum_date <= f.filing_date
    group by f.financial_key
),

base_metrics as (
    select
        f.financial_key as feature_key,
        f.ticker,
        coalesce(t.sector, 'Unclassified') as sector,
        coalesce(t.sub_sector, 'Unclassified') as sub_sector,
        coalesce(t.is_banking_sector, false) as is_banking_sector,
        coalesce(t.is_fca_monitoring, false) as is_fca_monitoring,
        f.fiscal_year,
        f.fiscal_quarter,
        f.filing_date,
        f.filing_date as as_of_date,
        pp.price_trade_date,
        pp.close_price_at_filing,
        coalesce(yp.prior_year_filing_date, pfy.prior_fy_filing_date) as prior_year_filing_date,
        f.revenue_idr,
        f.net_income_idr,
        f.operating_cf_idr,
        f.total_assets_idr,
        f.total_liabilities_idr,
        f.total_equity_idr,
        f.short_term_debt_idr,
        f.cash_and_equivalents_idr,
        f.retained_earnings_idr,
        f.ebit_idr,
        f.working_capital_idr,
        f.implied_shares,
        4.0 / cast(f.fiscal_quarter as double) as ann_mult,
        round(f.revenue_idr * (4.0 / cast(f.fiscal_quarter as double)), 2) as annualized_revenue_idr,
        round(f.net_income_idr * (4.0 / cast(f.fiscal_quarter as double)), 2) as annualized_net_income_idr,
        round(f.operating_cf_idr * (4.0 / cast(f.fiscal_quarter as double)), 2) as annualized_operating_cf_idr,
        round(f.ebit_idr * (4.0 / cast(f.fiscal_quarter as double)), 2) as annualized_ebit_idr,
        coalesce(
            round(f.eps * (4.0 / cast(f.fiscal_quarter as double)), 4),
            round((f.net_income_idr * (4.0 / cast(f.fiscal_quarter as double))) / nullif(f.implied_shares, 0.0), 4)
        ) as annualized_eps,
        round(f.total_equity_idr / nullif(f.implied_shares, 0.0), 4) as book_value_per_share,
        yp.prev_revenue_idr,
        yp.prev_net_income_idr,
        yp.prev_ebit_idr,
        yp.prev_total_assets_idr,
        yp.prev_total_liabilities_idr,
        yp.prev_cash_idr,
        yp.prev_working_capital_idr,
        pfy.prior_fy_revenue_idr,
        pfy.prior_fy_net_income_idr,
        coalesce(pd.trailing_12m_dps, 0.0) as trailing_12m_dps,
        coalesce(pd.dividend_streak_3y, 0) as dividend_streak_3y
    from fin f
    left join tickers t
        on t.ticker = f.ticker
    left join pit_prices pp
        on pp.financial_key = f.financial_key
       and pp.rn = 1
    left join yoy_prev yp
        on yp.financial_key = f.financial_key
       and yp.rn = 1
    left join prior_fy pfy
        on pfy.financial_key = f.financial_key
       and pfy.rn = 1
    left join pit_dividends pd
        on pd.financial_key = f.financial_key
),

forensic_indices as (
    select
        b.*,
        -- Valuation & growth ratios
        case
            when b.close_price_at_filing is not null
            then round(b.close_price_at_filing * b.implied_shares, 2)
            else null
        end as market_cap_idr,
        case
            when b.close_price_at_filing is not null and abs(coalesce(b.annualized_eps, 0.0)) > 0.0001
            then greatest(-9999.0, least(9999.0, round(b.close_price_at_filing / b.annualized_eps, 4)))
            else null
        end as per_ttm,
        case
            when b.close_price_at_filing is not null and abs(coalesce(b.book_value_per_share, 0.0)) > 0.0001
            then greatest(-9999.0, least(9999.0, round(b.close_price_at_filing / b.book_value_per_share, 4)))
            else null
        end as pbv,
        case
            when b.total_equity_idr > 0.0
            then greatest(-500.0, least(500.0, round((b.annualized_net_income_idr / b.total_equity_idr) * 100.0, 4)))
            else greatest(-500.0, round(-abs(b.annualized_net_income_idr / greatest(abs(b.total_equity_idr), 1.0)) * 100.0, 4))
        end as roe_pct,
        greatest(
            -999.0,
            least(999.0, coalesce(round(b.total_liabilities_idr / nullif(b.total_equity_idr, 0.0), 4), 999.0))
        ) as der,
        round(b.total_liabilities_idr / nullif(b.total_assets_idr, 0.0), 6) as leverage_assets_ratio,
        round(b.total_equity_idr / nullif(b.total_assets_idr, 0.0), 6) as equity_to_assets_ratio,
        case
            when b.prev_revenue_idr is not null and abs(b.prev_revenue_idr) > 0.0
            then greatest(-999.0, least(9999.0, round(((b.revenue_idr - b.prev_revenue_idr) / abs(b.prev_revenue_idr)) * 100.0, 4)))
            when b.prior_fy_revenue_idr is not null and abs(b.prior_fy_revenue_idr) > 0.0
            then greatest(-999.0, least(9999.0, round(((b.annualized_revenue_idr - b.prior_fy_revenue_idr) / abs(b.prior_fy_revenue_idr)) * 100.0, 4)))
            else null
        end as rev_growth_yoy_pct,
        case
            when b.prev_net_income_idr is not null and abs(b.prev_net_income_idr) > 0.0
            then greatest(-9999.0, least(9999.0, round(((b.net_income_idr - b.prev_net_income_idr) / abs(b.prev_net_income_idr)) * 100.0, 4)))
            when b.prior_fy_net_income_idr is not null and abs(b.prior_fy_net_income_idr) > 0.0
            then greatest(-9999.0, least(9999.0, round(((b.annualized_net_income_idr - b.prior_fy_net_income_idr) / abs(b.prior_fy_net_income_idr)) * 100.0, 4)))
            else null
        end as net_inc_growth_yoy_pct,
        case
            when b.close_price_at_filing is not null and b.close_price_at_filing > 0.0
            then greatest(0.0, least(100.0, round((b.trailing_12m_dps / b.close_price_at_filing) * 100.0, 4)))
            else 0.0
        end as dividend_yield_pct,

        -- 1. Cash-Flow Quality (Accruals Ratio)
        greatest(
            -10.0,
            least(
                10.0,
                coalesce(
                    round((b.annualized_net_income_idr - b.annualized_operating_cf_idr) / nullif(b.total_assets_idr, 0.0), 6),
                    0.0
                )
            )
        ) as accruals_ratio,

        -- 2. Altman Z''-Score (Emerging Market + Indonesian Banking Adaptation)
        case
            when b.is_banking_sector
            then (b.cash_and_equivalents_idr + b.working_capital_idr) / nullif(b.total_assets_idr, 0.0)
            else b.working_capital_idr / nullif(b.total_assets_idr, 0.0)
        end as altman_x1,
        b.retained_earnings_idr / nullif(b.total_assets_idr, 0.0) as altman_x2,
        b.annualized_ebit_idr / nullif(b.total_assets_idr, 0.0) as altman_x3,
        case
            when b.is_banking_sector
            then (b.total_equity_idr / nullif(b.total_assets_idr, 0.0)) / 0.10
            else coalesce(b.total_equity_idr / nullif(b.total_liabilities_idr, 0.0), 5.0)
        end as altman_x4,

        -- 3. Beneish M-Score component indices (clamped [0.2, 5.0]; coalesce INSIDE least/greatest
        -- because DuckDB/Postgres LEAST(5.0, NULL) ignores NULL and returns 5.0 instead of NULL)
        greatest(
            0.2,
            least(
                5.0,
                coalesce(
                    (greatest(b.working_capital_idr - b.cash_and_equivalents_idr, 0.0) / nullif(b.revenue_idr, 0.0))
                    / nullif(greatest(b.prev_working_capital_idr - b.prev_cash_idr, 0.0) / nullif(b.prev_revenue_idr, 0.0), 0.0),
                    1.0
                )
            )
        ) as beneish_dsri,
        greatest(
            0.2,
            least(
                5.0,
                coalesce(
                    (b.prev_ebit_idr / nullif(b.prev_revenue_idr, 0.0))
                    / nullif(b.ebit_idr / nullif(b.revenue_idr, 0.0), 0.0),
                    1.0
                )
            )
        ) as beneish_gmi,
        greatest(
            0.2,
            least(
                5.0,
                coalesce(
                    (1.0 - ((b.cash_and_equivalents_idr + greatest(b.working_capital_idr, 0.0)) / nullif(b.total_assets_idr, 0.0)))
                    / nullif(1.0 - ((b.prev_cash_idr + greatest(b.prev_working_capital_idr, 0.0)) / nullif(b.prev_total_assets_idr, 0.0)), 0.0),
                    1.0
                )
            )
        ) as beneish_aqi,
        greatest(
            0.2,
            least(5.0, coalesce(b.revenue_idr / nullif(b.prev_revenue_idr, 0.0), 1.0))
        ) as beneish_sgi,
        1.0 as beneish_depi,
        greatest(
            0.2,
            least(
                5.0,
                coalesce(
                    ((b.revenue_idr - b.ebit_idr) / nullif(b.revenue_idr, 0.0))
                    / nullif((b.prev_revenue_idr - b.prev_ebit_idr) / nullif(b.prev_revenue_idr, 0.0), 0.0),
                    1.0
                )
            )
        ) as beneish_sgai,
        greatest(
            -1.0,
            least(
                1.0,
                coalesce(
                    (b.annualized_net_income_idr - b.annualized_operating_cf_idr) / nullif(b.total_assets_idr, 0.0),
                    0.0
                )
            )
        ) as beneish_tata,
        greatest(
            0.2,
            least(
                5.0,
                coalesce(
                    (b.total_liabilities_idr / nullif(b.total_assets_idr, 0.0))
                    / nullif(b.prev_total_liabilities_idr / nullif(b.prev_total_assets_idr, 0.0), 0.0),
                    1.0
                )
            )
        ) as beneish_lvgi,

        -- 4. Short-Term Debt Maturity Pressure
        greatest(
            0.0,
            least(
                100.0,
                coalesce(
                    round(b.short_term_debt_idr / greatest(b.cash_and_equivalents_idr + b.operating_cf_idr, 1.0), 4),
                    0.0
                )
            )
        ) as short_term_debt_pressure
    from base_metrics b
),

scored as (
    select
        feature_key,
        ticker,
        sector,
        sub_sector,
        is_banking_sector,
        is_fca_monitoring,
        fiscal_year,
        fiscal_quarter,
        filing_date,
        as_of_date,
        price_trade_date,
        prior_year_filing_date,
        close_price_at_filing,
        market_cap_idr,
        annualized_eps,
        annualized_eps as ttm_eps,
        book_value_per_share,
        per_ttm,
        pbv,
        roe_pct,
        der,
        leverage_assets_ratio,
        equity_to_assets_ratio,
        rev_growth_yoy_pct,
        net_inc_growth_yoy_pct,
        trailing_12m_dps,
        dividend_yield_pct,
        dividend_streak_3y,
        accruals_ratio,
        greatest(
            -50.0,
            least(
                100.0,
                round(
                    6.56 * coalesce(altman_x1, 0.0)
                    + 3.26 * coalesce(altman_x2, 0.0)
                    + 6.72 * coalesce(altman_x3, 0.0)
                    + 1.05 * coalesce(altman_x4, 0.0)
                    + 3.25,
                    4
                )
            )
        ) as altman_z_score,
        greatest(
            -50.0,
            least(
                50.0,
                round(
                    -4.84
                    + 0.92 * beneish_dsri
                    + 0.528 * beneish_gmi
                    + 0.404 * beneish_aqi
                    + 0.892 * beneish_sgi
                    + 0.115 * beneish_depi
                    - 0.172 * beneish_sgai
                    + 4.679 * beneish_tata
                    - 0.327 * beneish_lvgi,
                    4
                )
            )
        ) as beneish_m_score,
        short_term_debt_pressure
    from forensic_indices
)

select
    s.*,
    round(
        cume_dist() over (
            partition by s.fiscal_year, s.fiscal_quarter, s.sector
            order by s.altman_z_score asc
        ) * 100.0,
        2
    ) as altman_z_sector_pct,
    round(
        cume_dist() over (
            partition by s.fiscal_year, s.fiscal_quarter, s.sector
            order by s.roe_pct asc
        ) * 100.0,
        2
    ) as roe_sector_pct,
    round(
        cume_dist() over (
            partition by s.fiscal_year, s.fiscal_quarter, s.sector
            order by s.leverage_assets_ratio asc
        ) * 100.0,
        2
    ) as der_sector_pct,
    round(
        cume_dist() over (
            partition by s.fiscal_year, s.fiscal_quarter, s.sector
            order by s.accruals_ratio asc
        ) * 100.0,
        2
    ) as accruals_sector_pct,
    round(
        cume_dist() over (
            partition by s.fiscal_year, s.fiscal_quarter, s.sector
            order by s.beneish_m_score asc
        ) * 100.0,
        2
    ) as beneish_m_sector_pct,
    current_timestamp as updated_at
from scored s
order by s.ticker, s.fiscal_year, s.fiscal_quarter
