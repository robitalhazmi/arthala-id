-- Singular test (AGENTS.md §5.3 Sector Awareness & Forensic Sanity):
-- 1. Indonesian banks (BBCA, BBRI, BMRI, BBNI) must be flagged `is_banking_sector = true`
--    and avoid structural-deposit Altman distress false positives when profitable.
-- 2. Negative-equity loss-making issuers must never receive positive ROE due to (-)/(-) sign flips.
select
    feature_key,
    ticker,
    is_banking_sector,
    roe_pct,
    altman_z_score
from {{ ref('feat_distress_anomaly') }}
where (ticker in ('BBCA', 'BBRI', 'BMRI', 'BBNI') and is_banking_sector = false)
   or (ticker in ('BBCA', 'BBRI', 'BMRI', 'BBNI') and roe_pct > 10.0 and altman_z_score < 2.60)
   or (annualized_eps < 0.0 and roe_pct > 0.0)
