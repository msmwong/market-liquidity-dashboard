# Market Liquidity Monitor

A **zero-dependency, auto-updating** institutional Market Liquidity dashboard powered by **100% keyless public data feeds**, pure Python 3.12 standard library, and self-contained offline HTML/SVG charts (zero external CDNs).

**Live Dashboard:** [https://msmwong.github.io/market-liquidity-dashboard/](https://msmwong.github.io/market-liquidity-dashboard/)  
**User Guide:** [USER_GUIDE.md](USER_GUIDE.md) — full explanation of all 5 layers, 22 scored indicators, formulas, publication lags & diagnostic playbook

---

## 5-Layer Institutional Liquidity Framework

| Pillar | Weight | Key Tracked Metrics |
|---|---:|---|
| **1. Fed Balance Sheet & Reserves** | 25% | Fed Net Liquidity (`WALCL − TGA − ON RRP`) 13W & YoY impulse, Bank Reserves (`% Nominal GDP` vs. 10% Ample / 8% Scarce bands), SOMA composition, Daily TGA (Treasury DTS), SRF / Discount Window / CB FX Swaps backstops |
| **2. Repo & Funding Plumbing** | 20% | `SOFR − IORB`, `SOFR − EFFR`, `SOFR − TGCR` (bps), `SOFR 99th − 1st pct` tail dispersion & volume, OFR cleared repo venues (FICC DVP, GCF, Tri-Party), Primary Dealer UST inventory & fails-to-deliver, 3M Fin/Non-Fin CP − T-Bill spreads |
| **3. Broad Money, Credit & MMFs** | 15% | US M2 (`YoY %`, 3M ann., `M2V` velocity), H.8 Commercial Bank Credit / Deposits / C&I Loans, Fed SLOOS tightening (inverted lead indicator), OFR Money Market Fund asset breakdown (Treasuries, Private Repo, Fed ON RRP) |
| **4. Global Liquidity & G5 M2** | 20% | G3/G4 Central Bank Balance Sheets (Fed, ECB, BoJ, BoE Reserves — toggle **USD vs. Constant-FX**), Global G5 Broad Money (US M2 + Eurozone M3 + China M2 + Japan M2 + UK M4), regional YoY pp contributions, China M2/M1 impulse, Broad USD / DXY, Global USD Stablecoin supply |
| **5. Collateral, Stress & Market Depth** | 20% | `MOVE` Treasury volatility ("collateral multiplier"), `VIX / VIX3M` term structure, OFR Financial Stress Index (33 daily variables by category & region), Chicago Fed `NFCI` / `ANFCI` (with Leverage/Credit/Risk subindices), `STLFSI4`, HY/IG/CCC OAS, and 20D rolling **Amihud Illiquidity** & dollar volume on `SPY`, `TLT`, `HYG` |

### Composite Market Liquidity Index (0–100)
Every indicator is aligned with explicit causal publication lags (H.4.1 `+1d`, PD/H.8 `+8–9d`, M2/G5 `+15–30d`, GDP/SLOOS `+35d`) and scored using a trailing **5-year rolling causal Z-score** (clipped to ±3σ, oriented so **higher = easier / more abundant liquidity**, mapped to `0–100`).

- **80–100:** `ABUNDANT / EASING` · **60–79:** `AMPLE / SUPPORTIVE` · **40–59:** `NEUTRAL / WATCH` · **20–39:** `TIGHTENING / FRAGILE` · **0–19:** `SCARCE / ACUTE STRESS`

---

## Live Keyless Public Data Sources

- **FRED** (41 series; optional `FRED_API_KEY` secret supported with automatic `fredgraph.csv` fallback)
- **NY Fed Markets Data API** (`SOFR`, `TGCR`, `BGCR`, `EFFR`, `SRF`/Repo ops, `ON RRP`, `SOMA`, Primary Dealer stats)
- **U.S. Treasury Fiscal Data API** (Daily Treasury Statement `TGA` closing balance)
- **Office of Financial Research (OFR)** (Daily `FSI` CSV + Short-Term Funding Monitor API for DVP/GCF/Tri-Party repo & MMF holdings)
- **ECB Data API** (Eurozone M3 — replacing discontinued FRED `MABMM301EZM189S`)
- **Bank of Japan Time-Series API** (Japan M2 `MD02` — replacing discontinued FRED `MYAGM2JPM189S`)
- **Bank of England IADB CSV** (UK M4 `LPMAUYN` & Weekly Reserves `RPWB55A`)
- **PBOC / EastMoney** (China M2 & M1 — replacing discontinued FRED `MYAGM2CNM189N`)
- **Yahoo Finance v8** (`^MOVE`, `^VIX`, `^VIX3M`, `DX-Y.NYB`, `^GSPC`, `GLD`, `BTC-USD`, `SPY`, `TLT`, `HYG`)
- **DefiLlama** (Global USD-pegged stablecoin circulating supply)

---

## Automated Schedule & Email Briefings

[`.github/workflows/update.yml`](.github/workflows/update.yml) runs on two UTC schedules (Hong Kong Time = UTC+8):
- **Daily Tue–Sat 08:00 AM HKT (`0 0 * * 2-6` UTC):** Refresh all feeds, rebuild JSON + HTML, commit to `main`, and deploy to GitHub Pages.
- **Weekly Monday 08:00 AM HKT (`0 0 * * 1` UTC):** Full refresh + commit + Pages deploy **plus weekly email briefing** (`data/weekly_email.html` + attached offline `market_liquidity_dashboard.html`).

### Optional GitHub Actions Secrets
Add under **Settings → Secrets and variables → Actions**:
- `GMAIL_USER` *(or `SMTP_USER`)*: Sender Gmail address
- `GMAIL_APP_PASSWORD` *(or `SMTP_PASS`)*: 16-character Google App Password
- `EMAIL_TO` *(optional)*: Comma-separated recipient emails (defaults to sender)
- `FRED_API_KEY` *(optional)*: Free FRED API key for extra reliability on cloud runner IPs

---

## 4 Ways to Refresh On Demand

1. **In-Browser Cloud Refresh (`↻ Refresh Data`):** Save a fine-grained GitHub PAT (`Actions: Read and write` scoped to this repo) in `localStorage` and dispatch `update.yml` with live progress polling and hot-reload.
2. **Pull Latest Published Data (No Token):** Pull the latest committed `data/liquidity_data.json` from GitHub inside any saved/emailed offline HTML copy.
3. **Local Interactive Server:**
   ```bash
   python3 update_dashboard.py --serve --port 8765
   ```
4. **CLI Helper:**
   ```bash
   ./scripts/refresh_now.sh --remote --email --reason "Post-H.4.1"
   ./scripts/refresh_now.sh --push --reason "Local refresh"
   ```
