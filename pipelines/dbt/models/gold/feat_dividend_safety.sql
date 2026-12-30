{{
    config(
        materialized='table',
        post_hook={"sql": "{{ export_lakehouse_parquet('gold/feat_dividend_safety', 'fiscal_year') }}", "transaction": false}
    )
}}

-- Gold v1.5 ML Feature Store: Dividend Sustainability & >25% Cut Probability Predictor.
-- Grain: one row per (ticker, fiscal_year) for cash-dividend-paying issuers with a leak-free
-- financial filing available on or before `fiscal_year`. Strictly zero lookahead leakage:
-- payout history windows use ONLY prior fiscal years (< fiscal_year), and financial ratios
-- match strictly where `matched_financial_fiscal_year <= fiscal_year`.

with annual_dividends_raw as (
    select
        ticker,
        cast(fiscal_year as integer) as fiscal_year,
        round(sum(dividend_per_share), 4) as annual_dps,
        count(*) as payout_events_count,
        max(cum_date) as latest_cum_date,
        round(avg(payout_ratio_pct), 2) as avg_reported_payout_ratio
    from {{ ref('fct_corporate_actions') }}
    where action_type = 'CASH_DIVIDEND'
      and fiscal_year is not null
      and coalesce(dividend_per_share, 0.0) > 0.0
    group by ticker, cast(fiscal_year as integer)
),

dividend_islands as (
    select
        d.*,
        d.fiscal_year - row_number() over (
            partition by d.ticker
            order by d.fiscal_year asc
        ) as streak_group,
        lag(d.fiscal_year) over (
            partition by d.ticker
            order by d.fiscal_year asc
        ) as prior_fiscal_year,
        lag(d.annual_dps) over (
            partition by d.ticker
            order by d.fiscal_year asc
        ) as prev_raw_dps,
        avg(d.annual_dps) over (
            partition by d.ticker
            order by d.fiscal_year asc
            rows between 3 preceding and 1 preceding
        ) as prior_3y_avg_dps
    from annual_dividends_raw d
),

dividend_history as (
    select
        di.*,
        case
            when di.prior_fiscal_year = di.fiscal_year - 1 then di.prev_raw_dps
            else null
        end as prev_annual_dps,
        case
            when di.prior_fiscal_year = di.fiscal_year - 1
                 and coalesce(di.prev_raw_dps, 0.0) > 0.0
                 and di.annual_dps < 0.75 * di.prev_raw_dps
            then 1
            else 0
        end as had_cut_gt_25pct_current,
        cast(
            least(
                10,
                row_number() over (
                    partition by di.ticker, di.streak_group
                    order by di.fiscal_year asc
                )
            ) as integer
        ) as dividend_streak_years
    from dividend_islands di
),

dividend_history_with_cuts as (
    select
        dh.*,
        cast(
            coalesce(
                sum(dh.had_cut_gt_25pct_current) over (
                    partition by dh.ticker
                    order by dh.fiscal_year asc
                    rows between 3 preceding and 1 preceding
                ),
                0
            ) as integer
        ) as prior_cut_count_3y
    from dividend_history dh
),

latest_fin_per_fy as (
    select
        fd.ticker,
        fd.sector,
        fd.sub_sector,
        fd.is_banking_sector,
        fd.fiscal_year as fin_fiscal_year,
        fd.fiscal_quarter as fin_fiscal_quarter,
        fd.filing_date as fin_filing_date,
        fd.annualized_eps,
        fd.roe_pct,
        fd.der,
        fd.leverage_assets_ratio,
        fd.equity_to_assets_ratio,
        fd.rev_growth_yoy_pct,
        fd.net_inc_growth_yoy_pct,
        fd.dividend_yield_pct,
        fd.accruals_ratio,
        fd.altman_z_score,
        fd.beneish_m_score,
        fd.short_term_debt_pressure,
        fd.altman_z_sector_pct,
        fd.roe_sector_pct,
        round(fq.operating_cf_idr * (4.0 / cast(fq.fiscal_quarter as double)), 2) as annualized_operating_cf_idr,
        fq.implied_shares,
        row_number() over (
            partition by fd.ticker, fd.fiscal_year
            order by fd.fiscal_quarter desc, fd.filing_date desc
        ) as fy_rn
    from {{ ref('feat_distress_anomaly') }} fd
    inner join {{ ref('fct_quarterly_financials') }} fq
        on fq.financial_key = fd.feature_key
),

fy_financials as (
    select * from latest_fin_per_fy where fy_rn = 1
),

-- Strict point-in-time ASOF join: attach the latest financial snapshot with
-- `fin_fiscal_year <= dividend.fiscal_year` so future filings can never leak backward.
pit_joined as (
    select
        dh.*,
        f.sector,
        f.sub_sector,
        f.is_banking_sector,
        f.fin_fiscal_year as matched_financial_fiscal_year,
        f.fin_fiscal_quarter as matched_financial_quarter,
        f.fin_filing_date as filing_date,
        f.annualized_eps,
        f.roe_pct,
        f.der,
        f.leverage_assets_ratio,
        f.equity_to_assets_ratio,
        f.rev_growth_yoy_pct,
        f.net_inc_growth_yoy_pct,
        f.dividend_yield_pct,
        f.accruals_ratio,
        f.altman_z_score,
        f.beneish_m_score,
        f.short_term_debt_pressure,
        f.altman_z_sector_pct,
        f.roe_sector_pct,
        f.annualized_operating_cf_idr,
        f.implied_shares,
        row_number() over (
            partition by dh.ticker, dh.fiscal_year
            order by f.fin_fiscal_year desc, f.fin_filing_date desc
        ) as fin_rn
    from dividend_history_with_cuts dh
    inner join fy_financials f
        on f.ticker = dh.ticker
       and f.fin_fiscal_year <= dh.fiscal_year
),

pit_latest as (
    select
        *,
        greatest(filing_date, latest_cum_date) as as_of_date,
        max(greatest(filing_date, latest_cum_date)) over () as panel_as_of_date
    from pit_joined
    where fin_rn = 1
)

select
    ticker || '_' || cast(fiscal_year as varchar) as dividend_feature_key,
    ticker,
    coalesce(sector, 'Unclassified') as sector,
    coalesce(sub_sector, 'Unclassified') as sub_sector,
    coalesce(is_banking_sector, false) as is_banking_sector,
    fiscal_year,
    matched_financial_fiscal_year,
    matched_financial_quarter,
    prior_fiscal_year,
    filing_date,
    as_of_date,
    latest_cum_date,
    -- IDX fiscal-year dividend completeness flag:
    -- Final RUPS/AGMS dividends for fiscal year Y are declared in March-June of Y+1
    -- (and OJK POJK 15/2020 mandates annual RUPS within 6 months, i.e. by June 30 of Y+1).
    -- Interim-only payouts during year Y (or Jan-Feb Y+1) stay false until the final cycle closes.
    case
        when (
            latest_cum_date is not null
            and latest_cum_date >= make_date(fiscal_year + 1, 3, 1)
        )
        or (
            panel_as_of_date is not null
            and panel_as_of_date >= make_date(fiscal_year + 1, 7, 1)
        )
        then true
        else false
    end as is_fy_dividend_complete,
    payout_events_count,
    annual_dps,
    prev_annual_dps,
    greatest(
        -100.0,
        least(
            500.0,
            coalesce(
                case
                    when prev_annual_dps is not null and prev_annual_dps > 0.0
                    then round(((annual_dps - prev_annual_dps) / prev_annual_dps) * 100.0, 2)
                    else null
                end,
                0.0
            )
        )
    ) as dps_growth_yoy_pct,
    greatest(
        0.0,
        least(
            5.0,
            coalesce(
                case
                    when prior_3y_avg_dps is not null and prior_3y_avg_dps > 0.0
                    then round(annual_dps / prior_3y_avg_dps, 4)
                    else null
                end,
                1.0
            )
        )
    ) as dps_3y_trend_ratio,
    greatest(
        0.0,
        least(
            500.0,
            coalesce(
                case
                    when annualized_eps is not null and annualized_eps > 0.0
                    then round((annual_dps / annualized_eps) * 100.0, 2)
                    else null
                end,
                avg_reported_payout_ratio,
                case
                    when annualized_eps is not null and annualized_eps <= 0.0 then 500.0
                    else 50.0
                end
            )
        )
    ) as payout_ratio_pct,
    -- Sector-aware cash/earnings dividend coverage (AGENTS.md §5.3):
    -- Banking issuers use earnings coverage (deposit/loan flows distort OCF);
    -- non-bank corporates use operating cash flow coverage over total cash dividends.
    greatest(
        -10.0,
        least(
            25.0,
            coalesce(
                case
                    when is_banking_sector
                    then round(annualized_eps / greatest(annual_dps, 0.01), 4)
                    else round(
                        annualized_operating_cf_idr / greatest(annual_dps * coalesce(implied_shares, 1.0), 1.0),
                        4
                    )
                end,
                1.0
            )
        )
    ) as cash_payout_coverage,
    dividend_streak_years,
    prior_cut_count_3y,
    dividend_yield_pct,
    roe_pct,
    der,
    coalesce(leverage_assets_ratio, 0.5) as leverage_assets_ratio,
    coalesce(equity_to_assets_ratio, 0.5) as equity_to_assets_ratio,
    rev_growth_yoy_pct,
    net_inc_growth_yoy_pct,
    accruals_ratio,
    altman_z_score,
    beneish_m_score,
    short_term_debt_pressure,
    altman_z_sector_pct,
    roe_sector_pct,
    current_timestamp as updated_at
from pit_latest
order by ticker, fiscal_year
