# Market Liquidity Monitor — User Guide

A practical reference explaining every metric, formula, publication lag, threshold, and workflow used in the **Market Liquidity Monitor** ([live dashboard](https://msmwong.github.io/market-liquidity-dashboard/) · [GitHub repository](https://github.com/msmwong/market-liquidity-dashboard)).

> [!NOTE]
> All data comes from **100% keyless public sources** refreshed automatically **Tue–Sat at 08:00 HKT** (plus a **Monday 08:00 HKT** refresh with the weekly email briefing). Every number in the guide matches the exact calculation implemented in `update_dashboard.py`.

---

## 1. The 5-Layer Liquidity Transmission Chain

Market liquidity cannot be summarized by a single number such as M2. Institutional desks separate **quantity** of liquidity (how much central bank and private money exists) from **price and friction** (how expensive or congested it is to fund collateral and transact without moving prices). The dashboard organizes **22 scored indicators** plus supplemental series into five linked layers:

```mermaid
flowchart LR
  L1["Layer 1: Fed Balance Sheet & Reserves (25%)"] --> L2["Layer 2: Repo & Money-Market Plumbing (20%)"]
  L2 --> L3["Layer 3: Broad Money, Credit & MMFs (15%)"]
  L2 --> L4["Layer 4: Global CBs, G5 M2 & USD (20%)"]
  L3 --> L5["Layer 5: Collateral Vol, Stress & Depth (20%)"]
  L4 --> L5
  L5 --> RA["Risk Assets (SPX, GLD, BTC)"]
```

- **Quantity layers (Layers 1, 3, and 4):** Track high-powered central bank reserves, Treasury/RRP drains, commercial-bank deposit/loan creation, global G5 broad money, and offshore USD supply.
- **Price / friction layers (Layers 2 and 5):** Track secured funding spreads (`SOFR − IORB`), intraday tail stress, dealer balance-sheet congestion, bond volatility (`MOVE` haircuts), systemic stress (`OFR FSI`, `NFCI`), credit spreads (`OAS`), and secondary-market ETF depth (`Amihud`).

---

## 2. Composite Scoring, Regimes & Zero-Look-Ahead Rules

### Causal Z-Score Normalization (0–100)

To prevent hindsight bias ("look-ahead"), every indicator is scored strictly using data available *as of that week*, aligned to a Friday-ending historical spine starting `2008-01-04`. For each indicator observation $x_t$ over a trailing **5-year rolling window** ($W = 260$ weeks; minimum `78` observations, or `52` observations for shorter-history SOFR, Primary Dealer, and Amihud series):

$$z_t = \text{clip}\!\left(s \cdot \frac{x_t - \mu_{[t-W+1,\,t]}}{\sigma_{[t-W+1,\,t]}},\; -3.0,\; +3.0\right)$$

$$\text{Score}_t = 50 + \frac{50}{3}\, z_t \quad \in [0,\; 100]$$

- **Orientation sign ($s$):** $s = +1$ when higher values mean *easier / more abundant* liquidity (e.g., Fed Net Liquidity growth, Bank Reserves `% GDP`, M2 growth). $s = -1$ (inverted) when higher values mean *tighter / more stressed* liquidity (e.g., `SOFR − IORB`, `MOVE`, `OFR FSI`, `SLOOS`, `HY OAS`, Broad USD strength).
- **Trailing 5Y baseline:** A score of `50` (`z = 0.0σ`) equals the indicator's 5-year rolling average. Because the baseline rolls forward, scores stay comparable across post-2020 ample-reserve and higher-rate regimes — though keep in mind a "tight" Z-score can still reflect a mild absolute level if the prior 5 years were unusually loose.

### Pillar Weights & Composite Aggregation

Each pillar averages its available indicator scores equally; the Composite Liquidity Score combines the five pillars with fixed, non-overfit weights (calculated whenever at least `45%` of total weight is available):

| Pillar | Weight | Scored Indicators Inside Pillar |
|---|---:|---|
| **1. Fed Balance Sheet & Reserves** | **25%** | Equal average of 5: Net Liquidity `13W %`, Net Liquidity `YoY %`, Reserves `% GDP`, Fed Backstops (inv.), `TGA + ON RRP` `13W` Drain (inv.) |
| **2. Repo & Funding Plumbing** | **20%** | Equal average of 5: `SOFR − IORB` 5D MA (inv.), `SOFR 99th − 1st` 5D MA (inv.), `SOFR − TGCR` 5D MA (inv.), `3M Fin CP − T-Bill` (inv.), PD UST Fails (inv.) |
| **3. Broad Money & Bank Credit** | **15%** | Equal average of 4: US M2 `YoY %`, Commercial Bank Credit `YoY %`, C&I Loans `YoY %`, Fed SLOOS Tightening (inv.) |
| **4. Global Liquidity & G5 M2** | **20%** | Equal average of 3: G3 CB Assets `YoY %` (USD), Global G5 Broad Money `YoY %` (USD), Broad USD `6M %` (inv.) |
| **5. Collateral, Stress & Depth** | **20%** | Equal average of 5 sub-slots: `MOVE` (inv.), `OFR FSI` (inv.), **mean(`NFCI`, `STLFSI4`)** (inv.), `HY OAS` (inv.), Composite ETF Amihud Z (inv.) |

> [!IMPORTANT]
> Inside **Pillar 5**, Chicago Fed `NFCI` and St. Louis Fed `STLFSI4` are averaged together into **one financial-conditions sub-slot** before averaging with `MOVE`, `OFR FSI`, `HY OAS`, and `ETF Amihud`. That prevents two similar US financial-conditions indices from double-counting inside the stress pillar.

### Regime, Signal & Impulse Classifications

| Composite / Pillar Score | Regime Label | Reading |
|---:|---|---|
| **80–100** | `ABUNDANT / EASING` | Broadly flush reserves, loose funding, expanding money/credit |
| **60–79** | `AMPLE / SUPPORTIVE` | Healthy cushions and constructive risk-asset liquidity backdrop |
| **40–59** | `NEUTRAL / WATCH` | Mixed signals; watch repo spreads, reserves, and USD direction |
| **20–39** | `TIGHTENING / FRAGILE` | Thin buffers or rising funding/collateral friction |
| **0–19** | `SCARCE / ACUTE STRESS` | Systemic liquidity crunch or severe funding/market dysfunction |

- **Individual Indicator Signal Badges (Scorecard):** `≥ 70` `EASING / AMPLE` · `52–69` `SUPPORTIVE` · `40–51` `NEUTRAL` · `25–39` `TIGHTENING` · `< 25` `STRESSED`.
- **13-Week Liquidity Impulse (`Overall_t − Overall_{t−13w}`):** `≥ +4.0 pts` = **Expanding** · `≤ −4.0 pts` = **Draining** · between `−4.0` and `+4.0 pts` = **Stable**.

### Publication-Lag Enforcement (Zero Look-Ahead)

Every series is shifted forward by a conservative calendar-day lag (`CausalSeries(..., lag_days=N)`) before aligning to weekly Friday dates:

| Lag | Feeds / Series | Rationale |
|---:|---|---|
| **`+0d`** | `MOVE`, `VIX`, `VIX3M`, `DXY`, `SPX`, `GLD`, `BTC`, `SPY`, `TLT`, `HYG`, NY Fed `SOFR`/`EFFR`/`TGCR`/`BGCR`/`SRF`/`ON RRP`, `IORB`/`IOER`, `T10Y2Y`, DefiLlama Stablecoins | Daily/real-time market prints and daily Desk operations |
| **`+1d`** | Fed H.4.1 (`WALCL`, `WRESBAL`, `WTREGEN`, `TREAST`, `WSHOMCB`, `WORAL`, `WLCFLPCL`, `SWPT`), Treasury DTS daily `TGA`, `OFR FSI`, FRED CP/T-Bill/FX/Broad USD/OAS | Wednesday H.4.1 released Thursday 16:30 ET; daily macro prints published T+1 |
| **`+5d`** | `ECBASSETSW`, BoE Reserves (`RPWB55A`), `NFCI`/`ANFCI` & subindices, `STLFSI4` | Weekly central bank & regional Fed release lag |
| **`+8–9d`** | Retail MMF (`WRMFNS`), NY Fed Primary Dealer stats (`PDPOSGST-TOT`, `PDFTD-USTET`, `PDSORA-UTSETTOT`), H.8 Bank Credit & Deposits (`TOTBKCR`, `DPSACBW027SBOG`) | Weekly survey / H.8 release schedule (following Thursday/Friday) |
| **`+15d`** | BoJ Total Assets (`JPNASSETS`), China PBOC M2 & M1 | Mid-month publication lag |
| **`+25–30d`** | US M2 (`M2SL`), C&I Loans (`BUSLOANS`), BoJ M2 (`MD02`), ECB M3 (`BSI`), BoE M4 (`LPMAUYN`) | Monthly monetary-aggregate reporting lag |
| **`+35–45d`** | Nominal GDP (`GDP`), `M2V`, Fed SLOOS (`DRTSCILM`), OFR MMF holdings (`+35d`), Flow of Funds Total MMF (`MMMFFAQ027S`, `+45d`) | Quarterly national accounts, bank survey, and SEC N-MFP filing lags |

---

## 3. Layer-by-Layer Metric Reference

### Layer 1 · Fed Balance Sheet, Net Liquidity & Reserves (`25%`)

Measures the raw **quantity of high-powered USD base liquidity** supplied by the Federal Reserve after accounting for cash locked up at the Treasury and Money Market Funds' reverse-repo facility.

| Scored Indicator | Source / Series | Formula | Orientation | What It Measures & Key Thresholds |
|---|---|---|---|---|
| **Fed Net Liquidity (`13W %`)** | FRED `WALCL`, `RRPONTSYD`, Treasury DTS `TGA` | `%Δ_13w(WALCL − TGA − ON RRP)` | Higher = easier | Quarterly momentum of spendable Fed liquidity. Persistent negative prints drain reserve growth; positive prints support risk assets. |
| **Fed Net Liquidity (`YoY %`)** | Same as above | `%Δ_52w(WALCL − TGA − ON RRP)` | Higher = easier | Annual high-powered liquidity trend; filters out short-term tax-date noise. |
| **Bank Reserves (`% Nominal GDP`)** | FRED `WRESBAL` ÷ `GDP` | `(WRESBAL / GDP) × 100` | Higher = easier | Key ample-reserves yardstick: **`≥ 10%` Ample**, **`8–10%` Watch**, **`< 8%` Scarce** (chart lines mark `10%` and `8%`). *(Note: the top KPI pill currently marks `< 9%` as `SCARCE`.)* |
| **Fed Backstops (`SRF + DW + Swaps`)** | NY Fed Repo/SRF + FRED `WORAL`, `WLCFLPCL`, `SWPT` | `max(SRF, WORAL) + DW + Swaps` (`$B`) | Lower = easier (inv.) | Non-market emergency cash borrowed from the Fed. Calm baseline is `< $10–15B`; sudden jumps signal acute funding pressure. |
| **`TGA + ON RRP` `13W` Drain** | Treasury DTS `TGA` + FRED `RRPONTSYD` | `Δ_13w(TGA + ON RRP)` (`$B`) | Lower = easier (inv.) | Positive values mean cash was *pulled out* of private banks into Fed liability buckets; negative values inject cash back into banks. |

**Supplemental Series on the Fed Tab:**
- **`WALCL` (Total Assets, `$T`):** Headline size of the Fed balance sheet (expanded by QE/RMP, reduced by QT).
- **Daily `TGA` (Treasury General Account, `$B`):** The U.S. Treasury's checking account at the Fed (sourced from the Daily Treasury Statement). Tax receipts (April, June, September, December) and net debt issuance push `TGA` *up* (draining bank reserves); government spending pushes `TGA` *down* (injecting reserves).
- **`ON RRP` Facility (`$B`):** Cash parked overnight at the Fed by eligible Money Market Funds. Falling `ON RRP` balances release cash into the financial system; once depleted, the buffer disappears.
- **SOMA Portfolio Composition (`$T`):** Breaks down Fed holdings into **T-Bills**, **Notes/Bonds/TIPS/FRN**, **MBS/CMBS**, and **Agencies** (NY Fed SOMA API). Useful to monitor QT runoff vs. Reserve Management Purchases (RMPs) in T-bills.
- **`13W QT / RMP Pace ($B/mo)`:** Tooltip metric showing `Δ_13w(WALCL) / 3`. Negative = net balance-sheet contraction (QT); positive = expansion (QE / T-bill RMPs).

> [!IMPORTANT]
> **Why `ON RRP` Depletion Matters:** Between 2021 and 2024, `TGA` rebuilds were mostly absorbed by MMFs pulling cash out of `ON RRP`, leaving bank reserves insulated. When `ON RRP` sits near zero (e.g., `~$0.7B` at end-Dec 2026), every dollar added to `TGA` comes **directly out of bank reserves** — as seen when `TGA` rose from `~$877B` to `~$948B` and Fed Net Liquidity dropped `~$71B` from `$5.88T` to `$5.81T` in late December 2026.

---

### Layer 2 · Repo & Money-Market Plumbing (`20%`)

Measures the **price and friction of overnight wholesale USD funding**. Because money-market rates react instantly to localized cash scarcity, plumbing stress typically surfaces *before* aggregate reserve totals look alarming.

| Scored Indicator | Source / Series | Formula | Orientation | What It Measures & Key Thresholds |
|---|---|---|---|---|
| **`SOFR − IORB` Spread (`5D MA`)** | NY Fed `SOFR` − FRED `IORB`/`IOER` | `5D MA((SOFR − IORB) × 100)` (bps) | Lower = easier (inv.) | Primary barometer of reserve scarcity. Negative/zero = abundant cash. Sustained **`+5 to +10+ bps`** outside quarter-end indicates tight dealer/bank cash. |
| **`SOFR 99th − 1st Pct` (`5D MA`)** | NY Fed `SOFR` percentiles | `5D MA((p99 − p1) × 100)` (bps) | Lower = easier (inv.) | Intraday tail dispersion across Treasury repo transactions. Normal: `10–15 bps`. Spikes `> 25–30 bps` flag fragmented funding distribution. |
| **`SOFR − TGCR` Spread (`5D MA`)** | NY Fed `SOFR` − `TGCR` | `5D MA((SOFR − TGCR) × 100)` (bps) | Lower = easier (inv.) | Spread between broad repo (incl. cleared bilateral FICC DVP) and tri-party general collateral. Widening signals dealer intermediation congestion. |
| **`3M Fin CP − 3M T-Bill`** | FRED `DCPF3M` − `DTB3` | `(DCPF3M − DTB3) × 100` (bps) | Lower = easier (inv.) | Post-LIBOR proxy for short-term bank funding stress (unsecured financial paper vs. risk-free bill). Calm: `< 15–20 bps` (can go slightly negative in rich collateral periods); stress: `> 40–50 bps`. |
| **PD Treasury Fails-to-Deliver** | NY Fed `PDFTD-USTET` | Value in `$B` | Lower = easier (inv.) | Dollar value of U.S. Treasury trades that failed to settle on time. Rising fails signal collateral scarcity or operational/balance-sheet bottlenecks. |

**Supplemental Series on the Repo Tab:**
- **Daily `SOFR − EFFR` & `SOFR 99th − IORB` (bps):** Compares secured repo (`SOFR`) to unsecured interbank Fed Funds (`EFFR`, anchored by FHLB lending) and tracks the costliest 1% of overnight trades relative to `IORB`.
- **Daily `SOFR` Volume (`$T`):** Total Treasury-collateralized overnight borrowing volume underpinning `SOFR` (often `~$3T+`).
- **OFR Cleared Repo Venues (`Spread to IORB` / `Volume $T` toggle):** Splits repo across **FICC DVP** (centrally cleared bilateral, specific-collateral/specials), **FICC GCF** (interdealer blind general collateral), and **Tri-Party** (excluding Fed operations). Persistent widening in `DVP` or `GCF` vs. `Tri-Party` flags levered-fund / dealer balance-sheet demand.
- **Primary Dealer Net UST Position (`PDPOSGST-TOT`, `$B`) & Repo Financing (`PDSORA-UTSETTOT`, `$B`):** Shows how much Treasury inventory dealers are absorbing on balance sheet and financing via repo. Record-high inventory narrows dealers' willingness to absorb auction supply or make markets during volatility shocks.
- **`3M Non-Fin CP − 3M T-Bill` (bps):** Corporate (non-bank) short-term funding spread; confirms whether stress is bank-specific or broad-economy.

> [!TIP]
> **Calendar Noise vs. Structural Scarcity:** One- or two-day spikes in `SOFR 99th − IORB` on **month-ends, quarter-ends (Mar/Jun/Sep/Dec), and corporate tax dates (15th of Jan/Apr/Jun/Sep)** are normal window-dressing effects. Worry when `SOFR − IORB` stays **persistently positive on regular mid-month days** *or* when Standing Repo Facility (`SRF`) take-up rises alongside fails.

---

### Layer 3 · Broad Money, Bank Credit & Money Market Funds (`15%`)

Captures **endogenous private-sector liquidity** — how rapidly commercial banks create deposits and extend credit to households and businesses, plus the size of cash-investor pools sitting in Money Market Funds.

| Scored Indicator | Source / Series | Formula | Orientation | What It Measures & Key Thresholds |
|---|---|---|---|---|
| **US M2 Money Supply (`YoY %`)** | FRED `M2SL` | `%Δ_52w(M2SL)` | Higher = easier | Broad domestic money (cash, checking/savings deposits, retail MMFs). Negative YoY is rare/contractionary; `4–7%` is historically normal expansion. |
| **Commercial Bank Credit (`YoY %`)** | FRED H.8 `TOTBKCR` | `%Δ_52w(TOTBKCR)` | Higher = easier | Total loans plus securities held on US commercial bank balance sheets. Tracks real-economy balance-sheet expansion. |
| **C&I Loan Growth (`YoY %`)** | FRED `BUSLOANS` | `%Δ_52w(BUSLOANS)` | Higher = easier | Commercial & Industrial corporate lending growth — direct gauge of business working-capital and credit availability. |
| **Fed SLOOS Tightening (C&I)** | FRED `DRTSCILM` | Net `%` tightening | Lower = easier (inv.) | Quarterly Senior Loan Officer Opinion Survey. **`> +20%`** signals tightening credit cycles; **near `0%` or negative** removes credit headwinds. |

**Supplemental Series on the Money & Credit Tab:**
- **`US M2 3M Annualized %` & `M2 Velocity (M2V)`:** Shows near-term money momentum (`3M ann.`) ahead of `YoY %`, alongside how quickly money circulates relative to nominal GDP (`M2V = GDP / M2`).
- **Bank Deposits (`DPSACBW027SBOG`, `YoY %`):** Tracks whether banks are retaining stable deposit funding to support credit creation.
- **MMF Dry Powder (`OFR Allocation` / `Total & Retail` toggle):** Combines Flow of Funds total MMFs (`MMMFFAQ027S`), weekly retail MMFs (`WRMFNS`), and OFR monthly SEC N-MFP holdings broken into **Treasuries**, **Private Repo**, and **Fed ON RRP**. Shows how much of the `~$8.5T+` cash pool is funding T-bills and dealers vs. parked passively at the Fed.

> [!NOTE]
> **Why `SLOOS` Leads:** Banks tighten lending standards *before* loan growth rolls over. Historically, turning points in inverted `SLOOS` lead `C&I Loan Growth YoY %` by **2 to 4 quarters** — making it the primary forward-looking series in Layer 3.

---

### Layer 4 · Global Central Banks, G5 Broad Money & Offshore USD (`20%`)

Risk assets price off **global, USD-translated liquidity**, not US conditions alone. Layer 4 combines live balance sheets and monetary aggregates from the five largest economies using official direct APIs (avoiding discontinued FRED international M2/M3 feeds).

| Scored Indicator | Source / Series | Formula | Orientation | What It Measures & Key Thresholds |
|---|---|---|---|---|
| **G3 CB Assets `YoY %` (USD)** | FRED `WALCL` + `ECBASSETSW`×`DEXUSEU` + `JPNASSETS`÷`DEXJPUS` | `%Δ_52w(Fed + ECB + BoJ in USD)` | Higher = easier | Combined USD value of the three largest DM central bank balance sheets. Captures global QE/QT impulse plus FX valuation effects. |
| **Global G5 M2/M3 `YoY %` (USD)** | US M2 + China M2 (PBOC) + Eurozone M3 (ECB) + Japan M2 (BoJ) + UK M4 (BoE) | `%Δ_52w(G5 total in USD)` | Higher = easier | Broad global money stock (`~$109T` USD) available to chase financial assets and support global trade/growth. |
| **Broad USD `6M %` Change** | FRED `DTWEXBGS` | `%Δ_26w(DTWEXBGS)` | Lower = easier (inv.) | Trade-weighted dollar strength (proxy for the **offshore Eurodollar financial channel**). A surging USD raises real debt-service burdens for non-US borrowers and tightens global credit. |

**Supplemental Series on the Global Tab:**
- **G3/G4 Central Bank Balance Sheets (`USD` vs. `Constant-FX` toggle):** Adds **BoE Weekly Reserves (`RPWB55A`)** alongside Fed, ECB, and BoJ. Toggling **`Constant-FX`** locks FX rates at `2020-01-03` so you can separate genuine local-currency tightening/easing (e.g., BoJ policy) from Yen/Euro depreciation effects.
- **Global G5 Broad Money (`$T` USD, `YoY %`, `3M Ann. %`):** Tracks total USD money stock alongside its shorter-term 3-month annualized impulse (often turns 1–2 quarters ahead of `YoY %`).
- **Regional Contributions (`pp`) / `China M2 & M1` toggle:** Decomposes G5 `YoY %` into exact percentage-point contributions from China, US, Eurozone, Japan, and UK. China M1 vs. M2 spread tracks domestic Chinese credit *transmission* (rising M1 relative to M2 signals improving corporate cash velocity).
- **`DXY` Index & USD Stablecoin Supply (DefiLlama, `$B` & `YoY %`):** Pairs the headline FX dollar index with 24/7 digital-dollar circulating supply (`peggedUSD` market cap) as a high-frequency marginal risk-liquidity barometer.

> [!TIP]
> **USD vs. Constant-FX:** In 2022–2026, a weaker Yen and Euro made USD-translated G3 balance sheets look sharply tighter than local-currency policy alone. Always click **`Constant-FX`** when you want to see *what central banks actually did*, and **`USD`** when you want to measure *global dollar-denominated liquidity pressure on assets*.

---

### Layer 5 · Collateral Multiplier, Systemic Stress & Market Depth (`20%`)

Measures whether **collateral velocity and secondary-market depth** allow financial intermediaries to turn base money into tradable liquidity. When bond volatility surges, lenders demand larger repo haircuts and dealer VaR limits shrink — cutting effective liquidity even without central bank tightening.

| Scored Indicator | Source / Series | Formula | Orientation | What It Measures & Key Thresholds |
|---|---|---|---|---|
| **`MOVE` Treasury Volatility** | Yahoo `^MOVE` | Daily index close | Lower = easier (inv.) | Implied volatility on 1M US Treasury options — the **"collateral multiplier"**. `< 90` benign; `100–120` elevated haircuts; `> 120–140` severe Treasury/repo stress. |
| **OFR Financial Stress Index** | OFR `fsi.csv` | 33-variable composite | Lower = easier (inv.) | Global daily stress relative to long-run average (`0` = normal). **`< 0`** loose/benign; **`> 0`** above-average stress; **`> +3 to +5`** systemic episode. |
| **Chicago Fed `NFCI` (+ `STLFSI4`)** | FRED `NFCI` + `STLFSI4` | Blended sub-slot inside Pillar 5 | Lower = easier (inv.) | Broad US financial conditions (`105` variables in `NFCI`, `18` in `STLFSI4`). **`0` = historical average**; negative = looser than average; positive = tighter. |
| **US High Yield `OAS`** | FRED `BAMLH0A0HYM2` | Option-adjusted spread (`%`) | Lower = easier (inv.) | Credit-risk liquidity premium paid by sub-investment-grade borrowers over Treasuries. Note: trailing 5Y Z-score flags widening *relative to recent history* even at moderate nominal spreads (`~3.5%`). |
| **ETF Amihud Illiquidity (Z)** | Yahoo `SPY`, `TLT`, `HYG` | Mean causal Z of 20D Amihud across 3 ETFs | Lower raw = easier (score higher = better) | Price impact per dollar traded (`(|R_t| / (C_t × V_t)) × 10^11`). Higher raw Amihud = thinner order books and worse execution depth. |

**Supplemental Series on the Stress & Depth Tab:**
- **`VIX` & `VIX / VIX3M` Term Structure:** Compares 30-day (`VIX`) vs. 3-month (`VIX3M`) implied equity volatility. Normal markets trade in **contango (`< 1.0`)**; **inversion (`> 1.0`)** marks acute near-term hedging demand and forced de-risking.
- **OFR FSI Decomposition (`By Category (5)` / `By Region (3)` toggle):** Breaks `OFR FSI` into **Credit**, **Funding**, **Volatility**, **Safe Assets**, and **Equity Valuation**, or regionally into **US**, **Other Advanced**, and **Emerging Markets** — pinpointing *where* stress is actually originating.
- **`ANFCI` & `NFCI Subindices` toggle:** Adjusted `NFCI` removes business-cycle macro noise to isolate pure financial conditions; the **Leverage**, **Credit**, and **Risk** subindices show whether tightening comes from balance-sheet leverage or risk pricing.
- **`IG OAS`, `CCC OAS` & `20D Dollar Volume ($B)` toggle:** Tracks lower-tier corporate distress (`CCC`) alongside investment-grade spreads (`IG`), and switches the depth chart from Amihud illiquidity to raw 20D average daily dollar turnover in `SPY`, `TLT`, and `HYG`.

> [!IMPORTANT]
> **Interpreting a "Tight" `HY OAS` Score:** If `HY OAS` sits around `3.5%` — historically low versus multi-decade recessions — it can still display a `TIGHTENING` badge if the trailing 5-year average was tighter (e.g., `~3.1%`). Check both the **Z-score** (recent momentum) and the **nominal level** on the chart before calling credit stressed.

---

## 4. Using the Overview Tab Tools

1. **Top KPI Strip & 5-Pillar Mini-Cards:** Give a 5-second health check. Click any pillar card (`Fed Balance Sheet`, `Repo & Plumbing`, etc.) to jump straight to that layer's charts.
2. **Key Observations:** Auto-generated on every refresh (`build_key_observations()`). Summarizes the composite regime, **breadth counts** (Supportive / Neutral / Tight), **Top Tailwinds**, **Key Drags**, 6 cross-layer narrative cards, and concrete downside/upside **Regime-Shift Triggers**. Pillar chips jump straight to their tabs; `Watchpoints` scrolls to the Scorecard.
3. **Liquidity vs. Risk Assets Overlay:** Pairs a selectable liquidity driver (`Global G5 M2`, `Fed Net Liquidity`, or `Composite Score`) against `S&P 500`, `Gold (GLD)`, or `Bitcoin (BTC-USD)` with a **Lead Shift toggle (`0W / +8W / +10W / +12W`)** and live Pearson `r` correlation over the selected timeframe.
   - *Statistical caveat:* Pearson `r` between two upward-trending **levels** (e.g., Global M2 `$T` vs. `S&P 500`) naturally runs high (`0.85–0.97`) because both grow over time. Use the overlay visually for **turning points and divergences**, and switch to `1Y` / `3Y` or compare against `Composite Score` to inspect cyclical sensitivity.
4. **Unified 22-Indicator Scorecard:** Filter by pillar pills (`All`, `Fed`, `Repo`, `Money & Credit`, `Global`, `Stress & Depth`) or live text search to inspect exact `As Of` dates, `1M Δ`, `3M Δ`, trailing 5Y Z-scores, `0–100` scores, and signal badges.

---

## 5. Cross-Layer Diagnostic Playbook

| Scenario Observed | Typical Meaning | What to Check Next |
|---|---|---|
| **Layer 2 (`SOFR − IORB`) tightens while Layer 5 (`VIX`/`OAS`) stays calm** | Reserve distribution friction, heavy Treasury settlement, or quarter-end dealer balance-sheet cap | Check if spike persists past turn date, whether `SRF` / Discount Window usage rises, and `TGA` cash balance direction |
| **Layer 3 (`M2`/`C&I`) strong while Layer 4 (`Broad USD` / `G3 CB`) tightens** | Domestic US credit cycle resilient, but offshore Eurodollar & EM liquidity facing FX headwinds | Compare `G5 M2` **USD vs. Constant-FX** and track China `M1 / M2` impulse |
| **`MOVE` spikes `> 110` without Fed tightening or `HY OAS` blowout** | Fiscal/duration supply shock or rate-path uncertainty compressing dealer VaR and collateral multiplier | Watch `OFR FSI` Funding & Volatility sub-components, `TLT` Amihud illiquidity, and PD net UST inventory |
| **All 5 layers drop toward `< 40` (`Tightening / Fragile`) with `13W` impulse `≤ −4`** | Synchronized liquidity contraction across base reserves, funding, credit, global money, and market depth | Monitor `VIX / VIX3M > 1.0`, `OFR FSI > 0`, `SLOOS` tightening, and central bank backstop interventions (`SRF`, swaps, RMPs) |

---

## 6. Update Cadence & Refresh Options

- **Automated GitHub Actions Schedule (`update.yml`):**
  - **Tue–Sat `08:00 AM HKT` (`00:00 UTC`):** Daily refresh across all 20 public feeds → commit to `main` → GitHub Pages deploy.
  - **Monday `08:00 AM HKT` (`00:00 UTC`):** Same full refresh **plus** weekly HTML email briefing (`data/weekly_email.html` with offline `market_liquidity_dashboard.html` attached).
- **Key Weekly Releases to Watch:** U.S. Treasury `DTS` (daily ~16:00 ET), NY Fed `SOFR` (daily ~08:00 ET), Fed `H.4.1` balance sheet & Primary Dealer stats (Thursday ~16:30 ET), `H.8` Bank Credit (Friday ~16:15 ET).
- **4-Way On-Demand Refresh (`↻ Refresh Data` button):** Local `--serve` API, one-click GitHub Actions dispatch (using a browser-local Fine-Grained PAT), zero-token **Pull Latest Published Data** from GitHub, or `./scripts/refresh_now.sh --remote`.
- **Feed Health Footer:** Scroll to the bottom of any tab to verify every provider's status (`LIVE`, `CACHED`, or `ERR`), latest observation date, transport (`fred_api`, `curl/http2`, `curl/http1.1`), and row count.

---

*Informational research documentation for the Market Liquidity Monitor — not investment advice.*
