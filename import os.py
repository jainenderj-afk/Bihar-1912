import os
import json
from datetime import datetime
import numpy as np
import pandas as pd
from supabase import create_client, Client

# ==============================================================================
# CONFIGURATION (Set via environment variables or replace directly)
# ==============================================================================
SUPABASE_URL = os.environ.get("SUPABASE_URL", "https://ywainvzbthzzgcpfvfhn.supabase.co")
SUPABASE_KEY = os.environ.get("SUPABASE_SERVICE_ROLE_KEY", "eyJhbGciOiJIUzI1NiIsInR5cCI6IkpXVCJ9.eyJpc3MiOiJzdXBhYmFzZSIsInJlZiI6Inl3YWludnpidGh6emdjcGZ2ZmhuIiwicm9sZSI6InNlcnZpY2Vfcm9sZSIsImlhdCI6MTc5NjM2NTQwOCwiZXhwIjoyMTExOTQxNDA4fQ.4PsglpcROO3UPv5EwvI4yOKybT0L-wkNS_zarrvV1Bg")
STORAGE_BUCKET = "daily-complaint-uploads"

# Consumer base (in 10,000s) for "Per 10k consumers" metric in Image 5
# Update from your Master Lists whenever consumer counts change
CONSUMER_BASE_10K = {
    "NBPDCL": 1471.0,  # ~1.471 Crore consumers
    "SBPDCL": 973.0    # ~0.973 Crore consumers
}


def get_supabase_client() -> Client:
    return create_client(SUPABASE_URL, SUPABASE_KEY)


def parse_hhmm_to_minutes(val) -> float:
    """Convert 'HH:MM' string (e.g., '04:14') to total minutes."""
    if pd.isna(val):
        return np.nan
    s = str(val).strip()
    if ":" in s:
        parts = s.split(":")
        try:
            return int(parts[0]) * 60 + int(parts[1])
        except ValueError:
            return np.nan
    return np.nan


def clean_str_id(series: pd.Series) -> pd.Series:
    """Clean numeric IDs (like CUSTOMER_ACCOUNT_NO, SM UNIQUEID) so trailing '.0' is stripped."""
    return (
        series.fillna("")
        .astype(str)
        .str.replace(r"\.0$", "", regex=True)
        .str.strip()
    )


def format_minutes_hhmm(mins: float) -> str:
    """Format float minutes into '03h 40m' for MTTR display."""
    if pd.isna(mins) or mins <= 0:
        return "00h 00m"
    total = int(round(mins))
    return f"{total // 60:02d}h {total % 60:02d}m"


# ==============================================================================
# STEP 1: INGEST & UPSERT DAILY FILE TO SUPABASE
# ==============================================================================
def ingest_and_upsert_file(filepath: str, supabase: Client) -> pd.DataFrame:
    """Reads daily XLSX/CSV, archives raw file to Storage, and upserts rows to Postgres."""
    filename = os.path.basename(filepath)
    df = pd.read_excel(filepath) if filepath.lower().endswith((".xlsx", ".xls")) else pd.read_csv(filepath)
    df.columns = [c.strip() for c in df.columns]

    # Archive raw file to Supabase Storage
    storage_path = f"raw/{datetime.now().strftime('%Y-%m-%d_%H%M%S')}_{filename}"
    with open(filepath, "rb") as f:
        supabase.storage.from_(STORAGE_BUCKET).upload(
            path=storage_path,
            file=f,
            file_options={"upsert": "true"}
        )

    # Standardize fields for DB upsert
    df["CREATE_DATE_DT"] = pd.to_datetime(df["CREATE_DATE"]).dt.normalize()
    report_date_str = df["CREATE_DATE_DT"].max().strftime("%Y-%m-%d")

    acct_clean = clean_str_id(df["CUSTOMER_ACCOUNT_NO"])
    sm_id_clean = clean_str_id(df["SM UNIQUEID"])
    ae_mob_clean = clean_str_id(df["AEMOBILE"])
    je_mob_clean = clean_str_id(df["JEMOBILE"])
    frt_mob_clean = clean_str_id(df["FRT_MOBILE"])

    records = []
    for idx, row in df.iterrows():
        # Filter out placeholder 1900-01-01 dates in ESCALATED_DATE / REOPEN_DATE
        esc_date = None
        if pd.notna(row.get("ESCALATED_DATE")):
            ts = pd.to_datetime(row["ESCALATED_DATE"], errors="coerce")
            if pd.notna(ts) and ts.year > 1950:
                esc_date = ts.isoformat()

        reopen_date = None
        if pd.notna(row.get("REOPEN_DATE")):
            ts = pd.to_datetime(row["REOPEN_DATE"], errors="coerce")
            if pd.notna(ts) and ts.year > 1950:
                reopen_date = ts.isoformat()

        closing_date = None
        if pd.notna(row.get("CLOSING_DATE")):
            ts = pd.to_datetime(row["CLOSING_DATE"], errors="coerce")
            if pd.notna(ts) and ts.year > 1950:
                closing_date = ts.isoformat()

        est_closure = None
        if pd.notna(row.get("ESTIMATE TIME OF CLOSURE")):
            ts = pd.to_datetime(row["ESTIMATE TIME OF CLOSURE"], errors="coerce")
            if pd.notna(ts) and ts.year > 1950:
                est_closure = ts.isoformat()

        records.append({
            "complaint_no": str(row["COMPLAINT_NO"]).strip(),
            "complaint_type": None if pd.isna(row.get("COMPLAINT_TYPE")) else str(row["COMPLAINT_TYPE"]).strip(),
            "complaint_subtype": None if pd.isna(row.get("COMPLAINT_SUBTYPE")) else str(row["COMPLAINT_SUBTYPE"]).strip(),
            "consumer_name": None if pd.isna(row.get("CONSUMER_NAME")) else str(row["CONSUMER_NAME"]).strip(),
            "customer_account_no": acct_clean.iloc[idx] or None,
            "complaint_details": None if pd.isna(row.get("COMPLAINT_DETAILS")) else str(row["COMPLAINT_DETAILS"]).strip(),
            "complaint_status": None if pd.isna(row.get("COMPLAINT_STATUS_AS_ON_SELECTED_DATE")) else str(row["COMPLAINT_STATUS_AS_ON_SELECTED_DATE"]).strip(),
            "create_date": row["CREATE_DATE_DT"].strftime("%Y-%m-%d"),
            "created_time": str(row.get("CREATED_TIME", "00:00:00"))[:8],
            "registered_by": None if pd.isna(row.get("REGISTERED_BY")) else str(row["REGISTERED_BY"]).strip(),
            "closing_details": None if pd.isna(row.get("CLOSING_DETAILS")) else str(row["CLOSING_DETAILS"]).strip(),
            "closing_date": closing_date,
            "closed_by_complaint": None if pd.isna(row.get("CLOSED_BY_COMPLAINT")) else str(row["CLOSED_BY_COMPLAINT"]).strip(),
            "source_of_complaint": None if pd.isna(row.get("SOURCE_OF_COMPLAINT")) else str(row["SOURCE_OF_COMPLAINT"]).strip(),
            "area_type": None if pd.isna(row.get("AREA_TYPE")) else str(row["AREA_TYPE"]).strip(),
            "area": None if pd.isna(row.get("AREA")) else str(row["AREA"]).strip(),
            "section": None if pd.isna(row.get("SECTION")) else str(row["SECTION"]).strip(),
            "subdivision": None if pd.isna(row.get("SUBDIVISION")) else str(row["SUBDIVISION"]).strip(),
            "division": None if pd.isna(row.get("DIVISION")) else str(row["DIVISION"]).strip(),
            "circle": None if pd.isna(row.get("CIRCLE")) else str(row["CIRCLE"]).strip(),
            "zone": None if pd.isna(row.get("ZONE")) else str(row["ZONE"]).strip(),
            "discom": None if pd.isna(row.get("DISCOM")) else str(row["DISCOM"]).strip(),
            "sla_time": None if pd.isna(row.get("SLA_TIME")) else str(row["SLA_TIME"]).strip(),
            "estimate_closure_time": est_closure,
            "user_responsible": None if pd.isna(row.get("USER RESPONSIBLE")) else str(row["USER RESPONSIBLE"]).strip(),
            "user_responsible_role": None if pd.isna(row.get("USER_RESPONSIBLE_ROLE")) else str(row["USER_RESPONSIBLE_ROLE"]).strip(),
            "sm_vendor": None if pd.isna(row.get("SM VENDOR")) else str(row["SM VENDOR"]).strip(),
            "sm_uniqueid": sm_id_clean.iloc[idx] or None,
            "complain_time_taken_hhmm": None if pd.isna(row.get("COMPLAIN_TIME_TAKEN_HHMM")) else str(row["COMPLAIN_TIME_TAKEN_HHMM"]).strip(),
            "aename": None if pd.isna(row.get("AENAME")) else str(row["AENAME"]).strip(),
            "aemobile": ae_mob_clean.iloc[idx] or None,
            "jename": None if pd.isna(row.get("JENAME")) else str(row["JENAME"]).strip(),
            "jemobile": je_mob_clean.iloc[idx] or None,
            "frt_name": None if pd.isna(row.get("FRT_NAME")) else str(row["FRT_NAME"]).strip(),
            "frt_mobile": frt_mob_clean.iloc[idx] or None,
            "reopen_complaint": str(row.get("REOPEN_COMPLAINT", "NO")).strip().upper(),
            "reopen_date": reopen_date,
            "officer_remarks": None if pd.isna(row.get("OFFICER_REMARKS")) else str(row["OFFICER_REMARKS"]).strip(),
            "fault_id": None if pd.isna(row.get("FAULT_ID")) else str(row["FAULT_ID"]).strip(),
            "fault_subtype": None if pd.isna(row.get("FAULT_SUBTYPE")) else str(row["FAULT_SUBTYPE"]).strip(),
            "escalated_level": None if pd.isna(row.get("ESCALATED_LEVEL")) else str(row["ESCALATED_LEVEL"]).strip(),
            "escalated_role": None if pd.isna(row.get("ESCALATED_ROLE")) else str(row["ESCALATED_ROLE"]).strip(),
            "escalated_date": esc_date,
            "section_id": int(row["SECTION_ID"]) if pd.notna(row.get("SECTION_ID")) else None,
            "report_date": report_date_str
        })

    # Batch upsert in chunks of 500
    for i in range(0, len(records), 500):
        supabase.table("complaints").upsert(records[i:i + 500]).execute()

    # Log upload metadata (powers Image 1 Overview & Upload History)
    supabase.table("upload_logs").insert({
        "file_name": filename,
        "report_date": report_date_str,
        "rows_processed": len(records),
        "storage_path": storage_path,
        "status": "SUCCESS"
    }).execute()

    return df


# ==============================================================================
# STEP 2: FETCH 60-DAY ROLLING WINDOW FROM SUPABASE
# ==============================================================================
def fetch_rolling_60d_window(supabase: Client) -> pd.DataFrame:
    """Pulls the last 60 days from Supabase so 7d/14d/30d trends & repeat consumers are accurate."""
    cutoff_date = (datetime.now() - pd.Timedelta(days=62)).strftime("%Y-%m-%d")
    all_rows = []
    page_size = 1000
    offset = 0

    while True:
        res = (
            supabase.table("complaints")
            .select("*")
            .gte("create_date", cutoff_date)
            .range(offset, offset + page_size - 1)
            .execute()
        )
        batch = res.data or []
        all_rows.extend(batch)
        if len(batch) < page_size:
            break
        offset += page_size

    df = pd.DataFrame(all_rows)
    # Map DB snake_case back to uppercase Excel schema keys for uniform processing
    rename_map = {
        "complaint_no": "COMPLAINT_NO",
        "complaint_type": "COMPLAINT_TYPE",
        "complaint_subtype": "COMPLAINT_SUBTYPE",
        "consumer_name": "CONSUMER_NAME",
        "customer_account_no": "CUSTOMER_ACCOUNT_NO",
        "complaint_status": "COMPLAINT_STATUS_AS_ON_SELECTED_DATE",
        "create_date": "CREATE_DATE",
        "created_time": "CREATED_TIME",
        "closing_date": "CLOSING_DATE",
        "source_of_complaint": "SOURCE_OF_COMPLAINT",
        "area_type": "AREA_TYPE",
        "section": "SECTION",
        "subdivision": "SUBDIVISION",
        "division": "DIVISION",
        "circle": "CIRCLE",
        "zone": "ZONE",
        "discom": "DISCOM",
        "sla_time": "SLA_TIME",
        "sm_vendor": "SM VENDOR",
        "complain_time_taken_hhmm": "COMPLAIN_TIME_TAKEN_HHMM",
        "aename": "AENAME",
        "aemobile": "AEMOBILE",
        "jename": "JENAME",
        "jemobile": "JEMOBILE",
        "frt_name": "FRT_NAME",
        "frt_mobile": "FRT_MOBILE",
        "reopen_complaint": "REOPEN_COMPLAINT",
        "fault_subtype": "FAULT_SUBTYPE",
        "escalated_level": "ESCALATED_LEVEL",
        "escalated_role": "ESCALATED_ROLE"
    }
    return df.rename(columns=rename_map)


# ==============================================================================
# STEP 3: BUILD COMPLETE DASHBOARD JSON PAYLOAD (IMAGES 2, 3, 4, 5, 6 + EXTRAS)
# ==============================================================================
def build_dashboard_payload(df_raw: pd.DataFrame, discom_filter: str = "ALL") -> dict:
    df = df_raw.copy()
    df.columns = [c.strip() for c in df.columns]

    # Normalize columns
    df["CREATE_DATE"] = pd.to_datetime(df["CREATE_DATE"]).dt.normalize()
    df["CREATED_HOUR"] = df["CREATED_TIME"].astype(str).str.slice(0, 2).apply(
        lambda x: int(x) if x.isdigit() and 0 <= int(x) <= 23 else 0
    )
    df["STATUS_UPPER"] = df["COMPLAINT_STATUS_AS_ON_SELECTED_DATE"].fillna("").astype(str).str.upper().str.strip()
    df["IS_CLOSED"] = df["STATUS_UPPER"].str.startswith("CLOSED")
    df["IS_IN_TIME"] = df["STATUS_UPPER"].str.contains("WITHIN")
    df["IS_BEYOND"] = df["STATUS_UPPER"].str.contains("BEYOND")
    df["IS_REOPENED"] = df["REOPEN_COMPLAINT"].fillna("NO").astype(str).str.upper().str.strip() == "YES"
    df["IS_ESCALATED"] = df["ESCALATED_LEVEL"].notna() & (df["ESCALATED_LEVEL"].astype(str).str.strip() != "")
    df["TIME_TAKEN_MIN"] = df["COMPLAIN_TIME_TAKEN_HHMM"].apply(parse_hhmm_to_minutes)
    df["CUSTOMER_ACCOUNT_NO"] = clean_str_id(df["CUSTOMER_ACCOUNT_NO"])
    df["SM VENDOR"] = df["SM VENDOR"].fillna("").astype(str).str.strip()

    # Date windows anchored on latest loaded day
    latest_date = df["CREATE_DATE"].max()
    month_start = latest_date.replace(day=1)
    last_7d_start = latest_date - pd.Timedelta(days=6)
    prior_7d_start = latest_date - pd.Timedelta(days=13)
    prior_7d_end = latest_date - pd.Timedelta(days=7)
    last_30d_start = latest_date - pd.Timedelta(days=29)
    last_14d_start = latest_date - pd.Timedelta(days=13)

    # Same days last month comparison
    prev_month_end_ref = month_start - pd.Timedelta(days=1)
    prev_month_start = prev_month_end_ref.replace(day=1)
    prev_month_same_day = min(prev_month_start + pd.Timedelta(days=latest_date.day - 1), prev_month_end_ref)

    # 1. State-level DISCOM split table (Image 5 bottom table)
    df_today_all = df[df["CREATE_DATE"] == latest_date]
    df_7d_all = df[(df["CREATE_DATE"] >= last_7d_start) & (df["CREATE_DATE"] <= latest_date)]
    total_today_bihar = len(df_today_all)
    discom_split = []
    for d_name in ["NBPDCL", "SBPDCL"]:
        cnt_today = int((df_today_all["DISCOM"] == d_name).sum())
        cnt_7d_avg = int(round((df_7d_all["DISCOM"] == d_name).sum() / 7.0, 0))
        share_pct = int(round((cnt_today / total_today_bihar * 100), 0)) if total_today_bihar else 0
        per_10k = round(cnt_today / CONSUMER_BASE_10K.get(d_name, 1000.0), 2)
        discom_split.append({
            "discom": d_name,
            "complaints_today": cnt_today,
            "share_pct": share_pct,
            "per_10k_consumers": per_10k,
            "avg_7d_per_day": cnt_7d_avg
        })

    # Apply DISCOM filter ('ALL', 'NBPDCL', or 'SBPDCL')
    if discom_filter != "ALL":
        df = df[df["DISCOM"] == discom_filter]

    df_today = df[df["CREATE_DATE"] == latest_date]
    df_7d = df[(df["CREATE_DATE"] >= last_7d_start) & (df["CREATE_DATE"] <= latest_date)]
    df_prior_7d = df[(df["CREATE_DATE"] >= prior_7d_start) & (df["CREATE_DATE"] <= prior_7d_end)]
    df_month = df[(df["CREATE_DATE"] >= month_start) & (df["CREATE_DATE"] <= latest_date)]
    df_prev_month_same = df[(df["CREATE_DATE"] >= prev_month_start) & (df["CREATE_DATE"] <= prev_month_same_day)]
    df_30d = df[(df["CREATE_DATE"] >= last_30d_start) & (df["CREATE_DATE"] <= latest_date)]

    # 2. Top 5 KPI Cards (Image 2) + Operational Extras
    month_total = len(df_month)
    month_closed = int(df_month["IS_CLOSED"].sum())
    disposal_pct = round((month_closed / month_total * 100), 1) if month_total else 0.0

    today_new = len(df_today)
    avg_7d_new = round(len(df_7d) / 7.0, 0)
    today_vs_7d_pct = round(((today_new - avg_7d_new) / avg_7d_new * 100), 1) if avg_7d_new else 0.0

    last_7d_total = len(df_7d)
    prior_7d_total = len(df_prior_7d)
    last_7d_vs_prior_pct = round(((last_7d_total - prior_7d_total) / prior_7d_total * 100), 1) if prior_7d_total else 0.0

    prev_month_same_total = len(df_prev_month_same)
    month_vs_prev_pct = round(((month_total - prev_month_same_total) / prev_month_same_total * 100), 1) if prev_month_same_total else 0.0

    pending_month = df_month[~df_month["IS_CLOSED"]]
    pending_count = len(pending_month)
    pending_beyond = int(pending_month["IS_BEYOND"].sum())
    closed_in_time_pct = round((df_month["IS_IN_TIME"].sum() / month_total * 100), 1) if month_total else 0.0

    avg_mttr_min = float(df_month["TIME_TAKEN_MIN"].mean()) if df_month["TIME_TAKEN_MIN"].notna().any() else 0.0
    reopen_rate_pct = round((df_month["IS_REOPENED"].sum() / month_total * 100), 2) if month_total else 0.0
    escalation_rate_pct = round((df_month["IS_ESCALATED"].sum() / month_total * 100), 1) if month_total else 0.0

    kpis = {
        "disposal_this_month": {"pct": disposal_pct, "closed": month_closed, "total": month_total},
        "latest_day_new": {"count": today_new, "vs_7d_avg_pct": today_vs_7d_pct, "avg_7d": int(avg_7d_new)},
        "last_7_days": {"count": last_7d_total, "vs_prev_7d_pct": last_7d_vs_prior_pct, "prev_7d": prior_7d_total},
        "this_month": {"count": month_total, "vs_same_days_last_month_pct": month_vs_prev_pct, "prev_month_same_days": prev_month_same_total},
        "pending_now": {"count": pending_count, "beyond_time_limit": pending_beyond, "closed_in_time_pct": closed_in_time_pct},
        "operational_extras": {
            "mttr_formatted": format_minutes_hhmm(avg_mttr_min),
            "mttr_minutes": round(avg_mttr_min, 1),
            "reopen_rate_pct": reopen_rate_pct,
            "escalation_rate_pct": escalation_rate_pct
        }
    }

    # 3. Daily Complaint Trend - Last 30 Days (Image 2 Stacked Bar)
    all_dates_30 = pd.date_range(last_30d_start, latest_date, freq="D")
    categories = [
        "Supply Related",
        "Smart Meter Related",
        "Bill Related",
        "Meter Related",
        "Miscellaneous",
        "Roof Top Solar"
    ]
    # Include any extra categories present in data
    for c in df["COMPLAINT_TYPE"].dropna().unique():
        if c not in categories:
            categories.append(c)

    daily_trend_30d = []
    for d in all_dates_30:
        day_slice = df_30d[df_30d["CREATE_DATE"] == d]
        by_cat = {cat: int((day_slice["COMPLAINT_TYPE"] == cat).sum()) for cat in categories}
        daily_trend_30d.append({
            "date": d.strftime("%Y-%m-%d"),
            "day_label": d.strftime("%d"),
            "total": len(day_slice),
            "by_category": by_cat
        })

    # 4. Category & Sub-Category Breakdowns with 14-Day Sparklines (Image 2)
    all_dates_14 = pd.date_range(last_14d_start, latest_date, freq="D")

    def build_breakdown(group_col: str, top_n: int = None, include_parent: bool = False) -> list:
        rows = []
        for name, grp_today in df_today.groupby(group_col):
            cnt_today = len(grp_today)
            cnt_7d_avg = round((df_7d[group_col] == name).sum() / 7.0, 0)
            chg_pct = round(((cnt_today - cnt_7d_avg) / cnt_7d_avg * 100), 1) if cnt_7d_avg else 0.0
            disp_pct = round((grp_today["IS_CLOSED"].sum() / cnt_today * 100), 1) if cnt_today else 0.0
            spark = [
                int(((df["CREATE_DATE"] == d) & (df[group_col] == name)).sum())
                for d in all_dates_14
            ]
            item = {
                "name": name,
                "new": cnt_today,
                "change_pct": chg_pct,
                "from_7d_avg": int(cnt_7d_avg),
                "disposed_pct": disp_pct,
                "sparkline_14d": spark
            }
            if include_parent:
                item["category"] = grp_today["COMPLAINT_TYPE"].mode().iloc[0] if not grp_today["COMPLAINT_TYPE"].empty else ""
            rows.append(item)
        rows.sort(key=lambda x: x["new"], reverse=True)
        return rows[:top_n] if top_n else rows

    category_breakdown = build_breakdown("COMPLAINT_TYPE")
    subcategory_breakdown = build_breakdown("COMPLAINT_SUBTYPE", top_n=12, include_parent=True)

    # 5. Geographical Drill-Down (Image 3: Circles, Divisions, Subdivisions, Sections)
    geo_levels = {}
    for level_key, col_name in [
        ("circles", "CIRCLE"),
        ("divisions", "DIVISION"),
        ("subdivisions", "SUBDIVISION"),
        ("sections", "SECTION")
    ]:
        level_rows = []
        for loc_name, grp_today in df_today.groupby(col_name):
            cnt_today = len(grp_today)
            share_pct = round((cnt_today / today_new * 100), 1) if today_new else 0.0
            cnt_7d_avg = round((df_7d[col_name] == loc_name).sum() / 7.0, 0)
            chg_pct = round(((cnt_today - cnt_7d_avg) / cnt_7d_avg * 100), 1) if cnt_7d_avg else 0.0
            disp_pct = round((grp_today["IS_CLOSED"].sum() / cnt_today * 100), 1) if cnt_today else 0.0
            main_sub = grp_today["COMPLAINT_SUBTYPE"].mode().iloc[0] if not grp_today["COMPLAINT_SUBTYPE"].empty else ""
            spark = [
                int(((df["CREATE_DATE"] == d) & (df[col_name] == loc_name)).sum())
                for d in all_dates_14
            ]
            ae_str = ""
            if grp_today["AENAME"].notna().any():
                ae_str = f"{grp_today['AENAME'].dropna().iloc[0]} ({grp_today['AEMOBILE'].dropna().iloc[0] if grp_today['AEMOBILE'].notna().any() else 'N/A'})"
            je_str = ""
            if grp_today["JENAME"].notna().any():
                je_str = f"{grp_today['JENAME'].dropna().iloc[0]} ({grp_today['JEMOBILE'].dropna().iloc[0] if grp_today['JEMOBILE'].notna().any() else 'N/A'})"

            level_rows.append({
                "name": loc_name,
                "discom": grp_today["DISCOM"].iloc[0],
                "circle": grp_today["CIRCLE"].iloc[0],
                "division": grp_today["DIVISION"].iloc[0],
                "new": cnt_today,
                "share_pct": share_pct,
                "change_pct": chg_pct,
                "from_7d_avg": int(cnt_7d_avg),
                "disposed_pct": disp_pct,
                "sparkline_14d": spark,
                "main_subcategory": main_sub,
                "ae_contact": ae_str,
                "je_contact": je_str
            })
        level_rows.sort(key=lambda x: x["new"], reverse=True)
        geo_levels[level_key] = level_rows

    # 6. Smart Meter Complaints by AMISP (Image 4 Bullet Bar Chart)
    sm_today = df_today[(df_today["COMPLAINT_TYPE"] == "Smart Meter Related") & (df_today["SM VENDOR"] != "")]
    sm_30d = df_30d[(df_30d["COMPLAINT_TYPE"] == "Smart Meter Related") & (df_30d["SM VENDOR"] != "")]
    amisp_stats = []
    for vendor in sm_30d["SM VENDOR"].unique():
        t_cnt = int((sm_today["SM VENDOR"] == vendor).sum())
        avg_30 = round((sm_30d["SM VENDOR"] == vendor).sum() / 30.0, 1)
        diff_pct = int(round(((t_cnt - avg_30) / avg_30 * 100), 0)) if avg_30 > 0 else 0
        amisp_stats.append({
            "vendor": vendor,
            "today": t_cnt,
            "avg_30d": avg_30,
            "diff_pct": diff_pct,
            "status_color": "red" if t_cnt > avg_30 * 1.05 else ("green" if t_cnt < avg_30 * 0.95 else "neutral")
        })
    amisp_stats.sort(key=lambda x: x["today"], reverse=True)

    # 7. Complaints by Hour (Image 4 Bar + 7d Avg Line)
    hourly_curve = []
    for hr in range(24):
        t_hr = int((df_today["CREATED_HOUR"] == hr).sum())
        avg_7d_hr = round((df_7d["CREATED_HOUR"] == hr).sum() / 7.0, 1)
        hourly_curve.append({
            "hour": f"{hr:02d}",
            "today": t_hr,
            "avg_7d": avg_7d_hr
        })

    # 8. Spikes & Auto-Generated "What Happened" Executive Bullets (Image 5)
    spikes = []
    for circle_name, grp_t in df_today.groupby("CIRCLE"):
        t_cnt = len(grp_t)
        u_avg = round((df_7d["CIRCLE"] == circle_name).sum() / 7.0, 0)
        ratio = round(t_cnt / u_avg, 1) if u_avg > 0 else 0.0
        if ratio >= 1.5 and t_cnt >= 5:
            top_sub = grp_t["COMPLAINT_SUBTYPE"].mode().iloc[0]
            sub_t = int((grp_t["COMPLAINT_SUBTYPE"] == top_sub).sum())
            sub_u = int(round(((df_7d["CIRCLE"] == circle_name) & (df_7d["COMPLAINT_SUBTYPE"] == top_sub)).sum() / 7.0, 0))
            spikes.append({
                "district": circle_name,
                "times_usual": ratio,
                "today": t_cnt,
                "usual_per_day": int(u_avg),
                "what_rose_most": f"{top_sub}: {sub_t} vs {sub_u}"
            })
    spikes.sort(key=lambda x: x["times_usual"], reverse=True)

    # Build top rising & falling sub-categories for narrative bullets
    sub_deltas = []
    for sub_name, grp_t in df_today.groupby("COMPLAINT_SUBTYPE"):
        t_c = len(grp_t)
        u_c = round((df_7d["COMPLAINT_SUBTYPE"] == sub_name).sum() / 7.0, 1)
        if u_c >= 2:
            pct = int(round(((t_c - u_c) / u_c * 100), 0))
            sub_deltas.append((sub_name, t_c, pct))
    sub_up = sorted([x for x in sub_deltas if x[2] > 0], key=lambda x: x[2], reverse=True)[:3]
    sub_down = sorted([x for x in sub_deltas if x[2] < 0], key=lambda x: x[2])[:3]

    avg_30d_daily = int(round(len(df_30d) / 30.0, 0))
    dir_pct = int(round(((avg_7d_new - avg_30d_daily) / avg_30d_daily * 100), 0)) if avg_30d_daily else 0
    sm_today_cnt = len(sm_today)
    sm_7d_avg = round(len(df_7d[df_7d["COMPLAINT_TYPE"] == "Smart Meter Related"]) / 7.0, 1)
    sm_vs_7d = int(round(((sm_today_cnt - sm_7d_avg) / sm_7d_avg * 100), 0)) if sm_7d_avg else 0

    narrative_bullets = [
        f"Split: NBPDCL {discom_split[0]['complaints_today']:,} ({discom_split[0]['share_pct']}% of complaints, {discom_split[0]['per_10k_consumers']} per 10k consumers); SBPDCL {discom_split[1]['complaints_today']:,} ({discom_split[1]['share_pct']}% of complaints, {discom_split[1]['per_10k_consumers']} per 10k consumers).",
        f"Direction: the last 7 days averaged {int(avg_7d_new):,} a day, {abs(dir_pct)}% {'above' if dir_pct >= 0 else 'below'} the 30-day average ({avg_30d_daily:,}).",
        f"Up most today vs the last 7 days: {', '.join([f'{n} {c} (+{p}%)' for n, c, p in sub_up]) if sub_up else 'No major surges'}.",
        f"Down most today vs the last 7 days: {', '.join([f'{n} {c} ({p}%)' for n, c, p in sub_down]) if sub_down else 'No major drops'}.",
        f"{len(spikes)} districts had a spike (total complaints at least 1.5 times their own last 7 days' average): {', '.join([s['district'] for s in spikes]) if spikes else 'None'}.",
        f"Smart-meter complaints {abs(sm_vs_7d)}% {'above' if sm_vs_7d >= 0 else 'below'} the 7-day average."
    ]

    # 9. Repeat Consumers by Division (Image 6: Top 8 in Last 7 Days)
    valid_accts_7d = df_7d[df_7d["CUSTOMER_ACCOUNT_NO"] != ""]
    acct_counts = valid_accts_7d.groupby(["DIVISION", "CIRCLE", "CUSTOMER_ACCOUNT_NO"]).size().reset_index(name="cnt")
    repeat_accts = acct_counts[acct_counts["cnt"] >= 2]
    repeat_divisions = []
    for (div_name, dist_name), grp in repeat_accts.groupby(["DIVISION", "CIRCLE"]):
        div_slice = valid_accts_7d[
            (valid_accts_7d["DIVISION"] == div_name)
            & (valid_accts_7d["CUSTOMER_ACCOUNT_NO"].isin(grp["CUSTOMER_ACCOUNT_NO"]))
        ]
        main_issue = div_slice["COMPLAINT_SUBTYPE"].mode().iloc[0] if not div_slice["COMPLAINT_SUBTYPE"].empty else ""
        repeat_divisions.append({
            "division": div_name,
            "repeat_consumers": int(grp["CUSTOMER_ACCOUNT_NO"].nunique()),
            "their_complaints": int(grp["cnt"].sum()),
            "district": dist_name,
            "main_issue": main_issue
        })
    repeat_divisions.sort(key=lambda x: x["repeat_consumers"], reverse=True)

    # 10. Extra Analytical Widgets (Root-Cause Faults, Channels, Urban/Rural)
    top_faults = [
        {"fault": k, "count": int(v)}
        for k, v in df_month["FAULT_SUBTYPE"].dropna().value_counts().head(8).items()
    ]
    source_mix = [
        {"source": k, "count": int(v)}
        for k, v in df_today["SOURCE_OF_COMPLAINT"].fillna("Unknown").value_counts().items()
    ]
    area_mix = [
        {"area_type": k, "count": int(v)}
        for k, v in df_today["AREA_TYPE"].fillna("Unknown").value_counts().items()
    ]

    return {
        "as_of_date": latest_date.strftime("%Y-%m-%d"),
        "as_of_formatted": latest_date.strftime("As on %a, %d %b %Y"),
        "discom_filter": discom_filter,
        "kpis": kpis,
        "daily_trend_30d": daily_trend_30d,
        "category_breakdown": category_breakdown,
        "subcategory_breakdown": subcategory_breakdown,
        "geographical": geo_levels,
        "smart_meter_amisp": amisp_stats,
        "hourly_complaints": hourly_curve,
        "what_happened_bullets": narrative_bullets,
        "spikes": spikes,
        "discom_split": discom_split,
        "repeat_consumers_top8": repeat_divisions[:8],
        "extra_insights": {
            "top_fault_subtypes": top_faults,
            "source_of_complaint": source_mix,
            "urban_rural_split": area_mix
        }
    }


# ==============================================================================
# STEP 4: RUN FULL PIPELINE & PUSH SNAPSHOTS TO SUPABASE
# ==============================================================================
def run_daily_pipeline(filepath: str):
    supabase = get_supabase_client()
    print(f"[1/3] Uploading & upserting {filepath} to Supabase...")
    ingest_and_upsert_file(filepath, supabase)

    print("[2/3] Fetching 60-day rolling dataset from Supabase...")
    df_60d = fetch_rolling_60d_window(supabase)

    print("[3/3] Building & publishing snapshots for Bihar (ALL), NBPDCL, and SBPDCL...")
    for scope, key in [("ALL", "latest_bihar"), ("NBPDCL", "latest_NBPDCL"), ("SBPDCL", "latest_SBPDCL")]:
        payload = build_dashboard_payload(df_60d, discom_filter=scope)
        supabase.table("dashboard_snapshots").upsert({
            "snapshot_key": key,
            "as_of_date": payload["as_of_date"],
            "payload": payload,
            "updated_at": datetime.utcnow().isoformat()
        }).execute()
        print(f"  -> Saved {key} (as of {payload['as_of_date']})")

    print("Pipeline completed successfully.")


if __name__ == "__main__":
    # Example invocation when called by your desktop uploader button:
    run_daily_pipeline("Sample Formate for XLSX data with hader.xlsx")