# openFDA reports: data quality findings (Jan–Mar 2025)

## Cleaning recommendations
1. **Normalize age to years** using patient_age_unit
   (800 decade ×10, 801 years, 802 months ÷12, 803 weeks ÷52, 804 days ÷365, 805 hours ÷8760).
   Then null out ages > 120 as invalid. Don't report a mean age until this is done.
2. **Cast `serious` to boolean.** It's stored as object; 0% null.
3. **Map sex codes** (1 = male, 2 = female); keep null as "unknown" (17.8%).
4. **Treat high num_drugs as a separate population.** Median 2, max 2,321. Flag reports
   with num_drugs > 50 for review; use median, not mean, in summaries.
5. **Missing age (39.6%)**: report it as a coverage metric; don't impute.

## Patterns that affect anomaly detection
- Volume drops ~85% on weekends (FDA business-day processing), so compare weekdays to weekdays.
- Holidays (e.g., Jan 1) look like anomalies; keep a holiday list.
- Weekend serious rate is higher than weekday (~0.68 vs ~0.55).
- Candidate anomaly: Tue Jan 14, 2025 (2,882 reports, ~35% below typical weekdays).

## Detector findings
- Masking: Jan 1 (holiday) in the baseline hid the Jan 14 drop (z −1.2 → −3.1 once excluded).
- Days near |z| = 3 flip with small baseline changes (Jan 8, Mar 7, Mar 14). Use severity
  tiers (3–4 watch, 4+ alert) rather than a hard cutoff.
- Top anomaly: Sat Feb 22, 2025, 3,883 reports vs ~736 expected (z 20.6), serious rate
  14% vs 48%, consistent with a bulk non-serious submission.