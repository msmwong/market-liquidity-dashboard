#!/usr/bin/env python3
"""
Zero-dependency SMTP email sender for Weekly Market Liquidity Monitor.

Supports BOTH secret naming conventions:
  - GMAIL_USER / GMAIL_APP_PASSWORD  (or SMTP_USER / SMTP_PASS)
  - EMAIL_TO                         (comma-separated recipients; defaults to sender)
  - SMTP_HOST                        (default: smtp.gmail.com)
  - SMTP_PORT                        (default: 465 SSL; also supports 587 STARTTLS)
  - EMAIL_FROM                       (optional display/from address)
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import smtplib
import ssl
import sys
from email.mime.application import MIMEApplication
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from pathlib import Path
from typing import Any, Dict


DEFAULT_DASHBOARD_URL = "https://msmwong.github.io/market-liquidity-dashboard/"


def build_plain_summary(dataset: Dict[str, Any], subject: str, dashboard_url: str, attach_name: str) -> str:
    m = dataset.get("meta", {})
    c = dataset.get("composite", {})
    k = dataset.get("kpis", {})
    lines = [
        subject,
        f"Refreshed: {m.get('generated_at_hkt', m.get('generated_at_utc', ''))}",
        f"Live Interactive Dashboard: {dashboard_url}",
        "",
        f"Composite Liquidity Score: {c.get('overall_score', 0):.1f}/100 ({c.get('overall_regime', {}).get('label', 'N/A')})",
        f"  4W Impulse: {c.get('impulse_4w', 0):+.1f} | 13W Impulse: {c.get('impulse_13w', 0):+.1f} ({c.get('impulse_label', 'N/A')})",
        f"  Fed Net Liquidity: ${k.get('fed_netliq_t', 0):.2f}T | Reserves % GDP: {k.get('res_gdp_pct', 0):.2f}% | SOFR-IORB: {k.get('sofr_iorb_bps', 0):+.1f} bps",
        f"  Global G5 M2 YoY: {k.get('g5_m2_yoy', 0):+.2f}% (${k.get('g5_m2_t', 0):.1f}T) | MOVE: {k.get('move', 0):.1f} | OFR FSI: {k.get('ofr_fsi', 0):+.2f}",
        "",
        "Pillar Scores:",
    ]
    for pkey in ("fed", "repo", "money", "global", "stress"):
        p = c.get("pillars", {}).get(pkey, {})
        lines.append(f"  - {p.get('label', pkey)} ({p.get('weight', 0)}%): {p.get('score', 0):.1f}/100 ({p.get('regime', {}).get('label', 'N/A')})")
    lines.append("")
    lines.append("Indicator Scorecard:")
    for row in dataset.get("scorecard", []):
        lines.append(
            f"- [{row.get('pillar', '')}] {row.get('label', '')} ({row.get('date', '—')}): "
            f"{row.get('display_val', '—')} | 3M: {row.get('delta_3m', '—')} | "
            f"Score: {row.get('score', 0):.1f} ({row.get('signal', {}).get('label', 'N/A')})"
        )
    if attach_name:
        lines.append(f"\nAttached: {attach_name} (self-contained offline interactive HTML dashboard)")
    return "\n".join(lines) + "\n"


def main() -> int:
    parser = argparse.ArgumentParser(description="Send weekly Market Liquidity Monitor email via SMTP.")
    parser.add_argument("--data-json", default="data/liquidity_data.json", help="Path to liquidity_data.json")
    parser.add_argument("--email-html", default="data/weekly_email.html", help="Path to inline HTML email body")
    parser.add_argument("--attach", default="market_liquidity_dashboard.html", help="Optional HTML attachment")
    parser.add_argument("--no-attach", action="store_true", help="Omit HTML attachment")
    parser.add_argument("--to", default="", help="Override recipient email(s), comma-separated")
    parser.add_argument("--dry-run", action="store_true", help="Build email and print summary without sending")
    parser.add_argument("--require-creds", action="store_true", help="Exit non-zero if SMTP credentials are missing")
    args = parser.parse_args()

    smtp_user = (os.environ.get("GMAIL_USER", "") or os.environ.get("SMTP_USER", "")).strip()
    smtp_pass = (os.environ.get("GMAIL_APP_PASSWORD", "") or os.environ.get("SMTP_PASS", "")).strip()
    smtp_host = (os.environ.get("SMTP_HOST", "") or "smtp.gmail.com").strip()
    port_raw = (os.environ.get("SMTP_PORT", "") or "").strip()
    smtp_port = int(port_raw) if port_raw.isdigit() else 465
    email_from = (os.environ.get("EMAIL_FROM", "") or smtp_user).strip()
    dashboard_url = (os.environ.get("DASHBOARD_URL", "") or DEFAULT_DASHBOARD_URL).strip()
    recipients_raw = (args.to or os.environ.get("EMAIL_TO", "") or smtp_user or "msmwongai@gmail.com").strip()
    recipients = [r.strip() for r in recipients_raw.split(",") if r.strip()]

    email_html_path = Path(args.email_html)
    if not email_html_path.exists():
        print(f"[ERR] Missing email HTML file: {email_html_path}. Run update_dashboard.py first.", file=sys.stderr)
        return 1
    html_body = email_html_path.read_text(encoding="utf-8")

    hkt_date = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(hours=8)).strftime("%Y-%m-%d")
    subject = f"Weekly Market Liquidity Monitor — {hkt_date}"
    dataset: Dict[str, Any] = {}
    data_path = Path(args.data_json)
    if data_path.exists():
        try:
            dataset = json.loads(data_path.read_text(encoding="utf-8"))
            c = dataset.get("composite", {})
            k = dataset.get("kpis", {})
            ov = c.get("overall_score")
            reg = c.get("overall_regime", {}).get("label", "")
            nl = k.get("fed_netliq_t")
            g5 = k.get("g5_m2_yoy")
            if ov is not None:
                subject = (
                    f"Weekly Market Liquidity ({hkt_date}) — "
                    f"Score {ov:.0f}/100 ({reg}) · Fed NL ${nl:.2f}T · G5 M2 {g5:+.1f}%"
                )
        except Exception:
            pass

    attach_path = None if (args.no_attach or not args.attach) else Path(args.attach)
    attach_name = attach_path.name if (attach_path and attach_path.exists()) else ""
    plain_fallback = build_plain_summary(dataset, subject, dashboard_url, attach_name)

    msg = MIMEMultipart("mixed")
    msg["Subject"] = subject
    msg["From"] = f"Market Liquidity Monitor <{email_from or 'noreply@example.com'}>"
    msg["To"] = ", ".join(recipients)

    alt = MIMEMultipart("alternative")
    alt.attach(MIMEText(plain_fallback, "plain", "utf-8"))
    alt.attach(MIMEText(html_body, "html", "utf-8"))
    msg.attach(alt)

    if attach_path and attach_path.exists():
        part = MIMEApplication(attach_path.read_bytes(), Name=attach_path.name)
        part["Content-Disposition"] = f'attachment; filename="{attach_path.name}"'
        msg.attach(part)

    raw_bytes = msg.as_bytes()

    if args.dry_run:
        print(f"[dry-run] Subject:    {subject}")
        print(f"[dry-run] From:       {msg['From']}")
        print(f"[dry-run] To:         {msg['To']}")
        print(f"[dry-run] SMTP:       {smtp_host}:{smtp_port}")
        print(f"[dry-run] Attachment: {attach_name or 'none'}")
        print(f"[dry-run] Total size: {len(raw_bytes):,} bytes")
        print("--- Plain Preview ---")
        print("\n".join(plain_fallback.splitlines()[:14]))
        return 0

    if not smtp_user or not smtp_pass:
        print(
            "[SKIP] Email not sent: GMAIL_USER/GMAIL_APP_PASSWORD (or SMTP_USER/SMTP_PASS) secrets are not configured.\n"
            "       Add them under Settings -> Secrets and variables -> Actions to enable Monday 08:00 HKT briefings."
        )
        return 1 if args.require_creds else 0

    context = ssl.create_default_context()
    if smtp_port == 465:
        with smtplib.SMTP_SSL(smtp_host, smtp_port, context=context, timeout=30) as server:
            server.login(smtp_user, smtp_pass)
            server.sendmail(email_from or smtp_user, recipients, raw_bytes)
    else:
        with smtplib.SMTP(smtp_host, smtp_port, timeout=30) as server:
            server.ehlo()
            server.starttls(context=context)
            server.ehlo()
            server.login(smtp_user, smtp_pass)
            server.sendmail(email_from or smtp_user, recipients, raw_bytes)

    print(f"[OK] Sent weekly Market Liquidity Monitor email to {', '.join(recipients)} ({len(raw_bytes):,} bytes)")
    print(f"     Subject: {subject}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
