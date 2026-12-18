# Databricks notebook source
# Databricks notebook source
import csv
import json
import os
import random
from datetime import datetime, timedelta, timezone
import pandas as pd

# =========================================================
# 1. Widgets, Action Resolution & Base Source CSVs
# =========================================================
DATASETS = [
    "regions",
    "stores",
    "calendar",
    "promotions",
    "product_family_map",
    "transactions",
    "returns",
    "order_amendments",
]
TRANSACTIONAL_DATASETS = {"transactions", "returns", "order_amendments"}
WIDGET_CHOICES         = ["none", "transactional", "all"] + DATASETS

dbutils.widgets.dropdown("catalog",              "maven_dev",     ["maven_dev", "maven_test", "maven_prod"])
dbutils.widgets.multiselect("overwrite_datasets", "none",         WIDGET_CHOICES)
dbutils.widgets.multiselect("append_datasets",    "transactional", WIDGET_CHOICES)
dbutils.widgets.dropdown("auto_init_empty",      "YES",           ["YES", "NO"])
dbutils.widgets.text("unrecoverable_rate",       "0.005")
dbutils.widgets.text("recoverable_rate",         "0.03")

CATALOG            = dbutils.widgets.get("catalog").strip()
AUTO_INIT_EMPTY    = dbutils.widgets.get("auto_init_empty") == "YES"
UNRECOVERABLE_RATE = float(dbutils.widgets.get("unrecoverable_rate").strip())
RECOVERABLE_RATE   = float(dbutils.widgets.get("recoverable_rate").strip())

RAW_ROOT = f"/Volumes/{CATALOG}/landing/raw_files"
if not os.path.exists(f"{RAW_ROOT}/products/MavenMarket_Products.csv") and os.path.exists(
    "/Volumes/maven_dev/landing/raw_files/products/MavenMarket_Products.csv"
):
    print(f"[INFO] {RAW_ROOT} is empty; reading immutable base CSVs from /Volumes/maven_dev/landing/raw_files")
    RAW_ROOT = "/Volumes/maven_dev/landing/raw_files"

SYN_ROOT = f"/Volumes/{CATALOG}/landing/synthetic_files"
RUN_TS   = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

def parse_selection(widget_name: str) -> set:
    raw = dbutils.widgets.get(widget_name)
    tokens = {x.strip() for x in raw.split(",") if x.strip() and x.strip() != "none"}
    if "all" in tokens:
        return set(DATASETS)
    selected = set()
    if "transactional" in tokens:
        selected |= TRANSACTIONAL_DATASETS
    selected |= (tokens & set(DATASETS))
    return selected

OVERWRITE_SET = parse_selection("overwrite_datasets")
APPEND_SET    = parse_selection("append_datasets")

overlap = OVERWRITE_SET & APPEND_SET
if overlap:
    raise ValueError(
        f"Datasets cannot be selected in BOTH overwrite_datasets and append_datasets: {sorted(overlap)}"
    )

for folder in DATASETS + ["test_drops"]:
    os.makedirs(f"{SYN_ROOT}/{folder}", exist_ok=True)

def _folder_has_files(folder_path: str) -> bool:
    return os.path.exists(folder_path) and any(
        os.path.isfile(os.path.join(folder_path, f)) and not f.startswith(".")
        for f in os.listdir(folder_path)
    )

def get_action(dataset: str) -> str:
    if dataset in OVERWRITE_SET:
        return "overwrite"
    if AUTO_INIT_EMPTY and not _folder_has_files(f"{SYN_ROOT}/{dataset}"):
        return "overwrite"
    if dataset in APPEND_SET:
        return "append"
    return "skip"

def clear_folder(folder_path: str):
    if not os.path.exists(folder_path):
        return
    for fname in os.listdir(folder_path):
        fpath = os.path.join(folder_path, fname)
        if os.path.isfile(fpath):
            os.remove(fpath)

def target_count(n: int, rate: float) -> int:
    return max(1, round(n * rate)) if (n > 0 and rate > 0) else 0

def next_valid_id(folder_path: str, id_col: str, bad_threshold: int, fallback_max: int) -> int:
    max_id = fallback_max
    if os.path.exists(folder_path):
        for fname in os.listdir(folder_path):
            if fname.endswith(".csv"):
                df_tmp = pd.read_csv(os.path.join(folder_path, fname), dtype=str)
                if id_col in df_tmp.columns:
                    nums = pd.to_numeric(df_tmp[id_col], errors="coerce").dropna()
                    nums = nums[nums < bad_threshold]
                    if not nums.empty:
                        max_id = max(max_id, int(nums.max()))
    return max_id + 1

def load_existing_valid_stores(base_stores_df: pd.DataFrame) -> list:
    store_ids = set(base_stores_df["store_id"].dropna().astype(int).tolist())
    st_dir = f"{SYN_ROOT}/stores"
    if os.path.exists(st_dir):
        for fname in os.listdir(st_dir):
            if fname.endswith(".csv"):
                df_s = pd.read_csv(os.path.join(st_dir, fname), dtype=str)
                if "store_id" in df_s.columns:
                    nums = pd.to_numeric(df_s["store_id"], errors="coerce").dropna().astype(int)
                    total_sq = pd.to_numeric(df_s.get("total_sqft"), errors="coerce")
                    groc_sq  = pd.to_numeric(df_s.get("grocery_sqft"), errors="coerce")
                    valid_mask = (nums > 0) & (nums < 9000) & (groc_sq <= total_sq)
                    store_ids.update(nums[valid_mask].tolist())
    return sorted(store_ids)

def load_existing_valid_promos(default_promos: list) -> list:
    promos = set(default_promos)
    pr_dir = f"{SYN_ROOT}/promotions"
    if os.path.exists(pr_dir):
        for fname in os.listdir(pr_dir):
            if fname.endswith(".csv"):
                df_p = pd.read_csv(os.path.join(pr_dir, fname), dtype=str)
                if {"promo_code", "discount_value", "start_date", "end_date"}.issubset(df_p.columns):
                    val = pd.to_numeric(df_p["discount_value"], errors="coerce")
                    valid = df_p[
                        df_p["promo_code"].notna()
                        & (df_p["promo_code"].str.strip() != "")
                        & ~df_p["promo_code"].str.startswith("BAD_")
                        & (val > 0)
                        & (df_p["start_date"] <= df_p["end_date"])
                    ]
                    promos.update(valid["promo_code"].str.strip().tolist())
    return sorted(promos)

RESOLVED_ACTIONS = {d: get_action(d) for d in DATASETS}
if all(a == "overwrite" for a in RESOLVED_ACTIONS.values()):
    random.seed(42)

products_df  = pd.read_csv(f"{RAW_ROOT}/products/MavenMarket_Products.csv")
customers_df = pd.read_csv(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv")
regions_df   = pd.read_csv(f"{RAW_ROOT}/regions/MavenMarket_Regions.csv")
stores_df    = pd.read_csv(f"{RAW_ROOT}/stores/MavenMarket_Stores.csv")

print(
    f"[OK] Catalog: '{CATALOG}' | Run ID: {RUN_TS}\n"
    f"     Actions: {RESOLVED_ACTIONS}\n"
    f"     Rates:   {UNRECOVERABLE_RATE:.2%} unrecoverable | {RECOVERABLE_RATE:.2%} recoverable"
)

# COMMAND ----------

# =========================================================
# 2. Dimensions: Regions, Stores, Calendar, Promotions, Family Map
# =========================================================
new_region_id     = None
new_store_id      = None
active_incr_promo = None

governed_sales_regions = regions_df["sales_region"].dropna().str.strip().unique().tolist()

# --- 2a. Regions ---
reg_action = RESOLVED_ACTIONS["regions"]
if reg_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/regions")
    reg_raw = pd.read_csv(f"{RAW_ROOT}/regions/MavenMarket_Regions.csv", dtype=str, keep_default_na=False)
    rec_idx = random.sample(range(len(reg_raw)), k=min(len(reg_raw), target_count(len(reg_raw), RECOVERABLE_RATE)))
    for idx in rec_idx:
        reg_raw.at[idx, "sales_region"] = f"  {reg_raw.at[idx, 'sales_region']}  "

    bad_reg_rows = []
    for i in range(target_count(len(reg_raw), UNRECOVERABLE_RATE)):
        if i % 2 == 0:
            bad_reg_rows.append({"region_id": "BAD_REG", "sales_district": "Corrupt", "sales_region": "North West"})
        else:
            bad_reg_rows.append({"region_id": str(900 + i), "sales_district": "Corrupt", "sales_region": ""})

    out_path = f"{SYN_ROOT}/regions/MavenMarket_Regions_{RUN_TS}.csv"
    pd.concat([reg_raw, pd.DataFrame(bad_reg_rows)], ignore_index=True).to_csv(out_path, index=False)
    print(f"[OVERWRITE] regions -> {out_path} ({len(reg_raw)} valid [{len(rec_idx)} recoverable] + {len(bad_reg_rows)} unrecoverable)")

elif reg_action == "append":
    new_region_id = next_valid_id(f"{SYN_ROOT}/regions", "region_id", 900, int(regions_df["region_id"].max()))
    # Map new sales_district to an existing governed sales_region so Unity Catalog RLS & regional KPIs stay aligned
    parent_region = random.choice(governed_sales_regions)
    region_val    = f"  {parent_region}  " if RECOVERABLE_RATE > 0 else parent_region
    reg_incr_rows = [
        {"region_id": str(new_region_id), "sales_district": f"District {RUN_TS[-4:]}", "sales_region": region_val}
    ]
    if UNRECOVERABLE_RATE > 0:
        reg_incr_rows.append({"region_id": "BAD_REG", "sales_district": "CorruptIncr", "sales_region": "North West"})

    reg_incr_path = f"{SYN_ROOT}/regions/MavenMarket_Regions_incr_{RUN_TS}.csv"
    pd.DataFrame(reg_incr_rows).to_csv(reg_incr_path, index=False)
    print(f"[APPEND]    regions -> {reg_incr_path} (new region_id={new_region_id} in '{parent_region}', rows={len(reg_incr_rows)})")
else:
    print("[SKIP]      regions")

# --- 2b. Stores ---
st_action = RESOLVED_ACTIONS["stores"]
if st_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/stores")
    st_raw = pd.read_csv(f"{RAW_ROOT}/stores/MavenMarket_Stores.csv", dtype=str, keep_default_na=False)
    rec_idx = random.sample(range(len(st_raw)), k=min(len(st_raw), target_count(len(st_raw), RECOVERABLE_RATE)))
    for idx in rec_idx:
        st_raw.at[idx, "store_name"] = f" {st_raw.at[idx, 'store_name']} "

    bad_st_rows = []
    for i in range(target_count(len(st_raw), UNRECOVERABLE_RATE)):
        sample_row = st_raw.iloc[0].to_dict()
        if i % 2 == 0:
            sample_row["store_id"]     = str(9000 + i)
            sample_row["total_sqft"]   = "10000"
            sample_row["grocery_sqft"] = "25000"
        else:
            sample_row["store_id"] = "BAD_STORE"
        bad_st_rows.append(sample_row)

    out_path = f"{SYN_ROOT}/stores/MavenMarket_Stores_{RUN_TS}.csv"
    pd.concat([st_raw, pd.DataFrame(bad_st_rows)], ignore_index=True).to_csv(out_path, index=False)
    print(f"[OVERWRITE] stores -> {out_path} ({len(st_raw)} valid [{len(rec_idx)} padded] + {len(bad_st_rows)} unrecoverable)")

elif st_action == "append":
    st_raw       = pd.read_csv(f"{RAW_ROOT}/stores/MavenMarket_Stores.csv", dtype=str, keep_default_na=False)
    new_store_id = next_valid_id(f"{SYN_ROOT}/stores", "store_id", 9000, int(stores_df["store_id"].max()))
    linked_reg   = new_region_id if new_region_id is not None else int(regions_df["region_id"].iloc[0])
    st_incr_path = f"{SYN_ROOT}/stores/MavenMarket_Stores_incr_{RUN_TS}.csv"

    store_label = f"Store {new_store_id} (Incr {RUN_TS[-4:]})"
    valid_store = st_raw.iloc[0].to_dict()
    valid_store["store_id"]     = str(new_store_id)
    valid_store["region_id"]    = str(linked_reg)
    valid_store["store_name"]   = f" {store_label} " if RECOVERABLE_RATE > 0 else store_label
    valid_store["total_sqft"]   = "28000"
    valid_store["grocery_sqft"] = "19000"

    st_incr_rows = [valid_store]
    if UNRECOVERABLE_RATE > 0:
        bad_store = st_raw.iloc[0].to_dict()
        bad_store["store_id"]     = str(9000 + int(RUN_TS[-3:]))
        bad_store["total_sqft"]   = "10000"
        bad_store["grocery_sqft"] = "25000"
        st_incr_rows.append(bad_store)

    pd.DataFrame(st_incr_rows).to_csv(st_incr_path, index=False)
    print(f"[APPEND]    stores -> {st_incr_path} (new store_id={new_store_id}, region_id={linked_reg}, rows={len(st_incr_rows)})")
else:
    print("[SKIP]      stores")

# --- 2c. Calendar (2024-2027, keeping all 7 columns for Silver schema & repair compatibility) ---
cal_action = RESOLVED_ACTIONS["calendar"]
if cal_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/calendar")
    cal_dates = pd.date_range(start="2024-01-01", end="2027-12-31", freq="D")
    calendar_df = pd.DataFrame({
        "date":        cal_dates.strftime("%m/%d/%Y"),
        "year":        cal_dates.year.astype(str),
        "quarter":     cal_dates.quarter.astype(str),
        "month":       cal_dates.month.astype(str),
        "month_name":  cal_dates.strftime("%B"),
        "day_of_week": cal_dates.strftime("%A"),
        "is_weekend":  (cal_dates.dayofweek >= 5).astype(str),
    })
    rec_idx = random.sample(range(len(calendar_df)), k=target_count(len(calendar_df), RECOVERABLE_RATE))
    for i, idx in enumerate(rec_idx):
        if i % 2 == 0:
            calendar_df.at[idx, "year"] = ""
        else:
            calendar_df.at[idx, "is_weekend"] = ""

    n_bad_cal = target_count(len(calendar_df), UNRECOVERABLE_RATE)
    bad_cal = pd.DataFrame([{
        "date": "INVALID_DATE", "year": "2026", "quarter": "1",
        "month": "1", "month_name": "January", "day_of_week": "Monday", "is_weekend": "False",
    } for _ in range(n_bad_cal)])

    out_path = f"{SYN_ROOT}/calendar/MavenMarket_Calendar_2024_2027_{RUN_TS}.csv"
    pd.concat([calendar_df, bad_cal], ignore_index=True).to_csv(out_path, index=False)
    print(f"[OVERWRITE] calendar -> {out_path} ({len(calendar_df)} valid [{len(rec_idx)} recoverable] + {n_bad_cal} unrecoverable)")

elif cal_action == "append":
    max_dt = pd.Timestamp("2024-01-01")
    for fname in os.listdir(f"{SYN_ROOT}/calendar"):
        if fname.endswith(".csv"):
            df_c = pd.read_csv(f"{SYN_ROOT}/calendar/{fname}", dtype=str)
            parsed = pd.to_datetime(df_c["date"], format="%m/%d/%Y", errors="coerce").dropna()
            if not parsed.empty:
                max_dt = max(max_dt, parsed.max())

    # Stay within 2024-2027 by refreshing a 30-day active window once 2027-12-31 is already populated
    if max_dt < pd.Timestamp("2027-12-31"):
        next_start = max_dt + timedelta(days=1)
        end_bound  = min(next_start + timedelta(days=29), pd.Timestamp("2027-12-31"))
        ext_dates  = pd.date_range(start=next_start, end=end_bound, freq="D")
    else:
        anchor_start = pd.Timestamp(datetime.now(timezone.utc).date()).replace(day=1)
        ext_dates    = pd.date_range(start=anchor_start, periods=30, freq="D")

    ext_df = pd.DataFrame({
        "date":        ext_dates.strftime("%m/%d/%Y"),
        "year":        ext_dates.year.astype(str),
        "quarter":     ext_dates.quarter.astype(str),
        "month":       ext_dates.month.astype(str),
        "month_name":  ext_dates.strftime("%B"),
        "day_of_week": cal_dates.strftime("%A") if False else ext_dates.strftime("%A"),
        "is_weekend":  (ext_dates.dayofweek >= 5).astype(str),
    })
    if RECOVERABLE_RATE > 0 and not ext_df.empty:
        ext_df.at[0, "year"] = ""

    frames = [ext_df]
    if UNRECOVERABLE_RATE > 0:
        frames.append(pd.DataFrame([{
            "date": "INVALID_DATE", "year": str(ext_dates[0].year), "quarter": "1",
            "month": "1", "month_name": "January", "day_of_week": "Saturday", "is_weekend": "True",
        }]))

    cal_incr_path = f"{SYN_ROOT}/calendar/MavenMarket_Calendar_incr_{RUN_TS}.csv"
    pd.concat(frames, ignore_index=True).to_csv(cal_incr_path, index=False)
    print(f"[APPEND]    calendar -> {cal_incr_path} ({len(ext_df)} valid days in {ext_dates[0].date()}..{ext_dates[-1].date()})")
else:
    print("[SKIP]      calendar")

# --- 2d. Promotions ---
promo_action = RESOLVED_ACTIONS["promotions"]
if promo_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/promotions")
    promotions = [
        ("WELCOME10", "New Member 10% Off",       "PERCENT", "10.0", "2024-01-01", "2027-12-31"),
        ("FESTIVE",   "Festive Season 15% Off",   "PERCENT", "15.0", "2024-01-01", "2027-12-31"),
        ("LOYALTY",   "Loyalty Flat $5 Off",      "FLAT",     "5.0", "2024-01-01", "2027-12-31"),
        ("SUMMER20",  "Summer Clearance 20% Off", "PERCENT", "20.0", "2024-06-01", "2027-08-31"),
        ("BULK10",    "Bulk Buy $10 Off",         "FLAT",    "10.0", "2024-01-01", "2027-12-31"),
        ("GOLDVIP",   "Golden Card 12% Off",      "PERCENT", "12.0", "2024-01-01", "2027-12-31"),
        ("FLASH5",    "Flash Sale 5% Off",        "PERCENT",  "5.0", "2024-01-01", "2027-12-31"),
        ("FREESHIP",  "Free Shipping Credit",     "FLAT",     "3.5", "2024-01-01", "2027-12-31"),
        ("WEEKEND8",  "Weekend Special 8% Off",   "PERCENT",  "8.0", "2024-01-01", "2027-12-31"),
        ("FAMILY15",  "Family Pack $15 Off",      "FLAT",    "15.0", "2024-01-01", "2027-12-31"),
        ("APPONLY",   "Mobile App 7% Off",        "PERCENT",  "7.0", "2024-01-01", "2027-12-31"),
        ("NEWYEAR25", "New Year 25% Off",         "PERCENT", "25.0", "2024-12-25", "2027-01-15"),
    ]
    promo_df = pd.DataFrame(
        promotions,
        columns=["promo_code", "promo_name", "discount_type", "discount_value", "start_date", "end_date"],
    )
    rec_idx = random.sample(range(len(promo_df)), k=target_count(len(promo_df), RECOVERABLE_RATE))
    for idx in rec_idx:
        promo_df.at[idx, "discount_type"] = promo_df.at[idx, "discount_type"].lower()

    bad_promos = []
    for i in range(target_count(len(promo_df), UNRECOVERABLE_RATE)):
        if i % 2 == 0:
            bad_promos.append(("BAD_NEG_PROMO", "Broken Discount", "PERCENT", "-15.0", "2024-01-01", "2027-12-31"))
        else:
            bad_promos.append(("BAD_DATE_PROMO", "Inverted Dates", "FLAT", "5.0", "2026-12-31", "2024-01-01"))

    out_path = f"{SYN_ROOT}/promotions/promotions_{RUN_TS}.csv"
    pd.concat([promo_df, pd.DataFrame(bad_promos, columns=promo_df.columns)], ignore_index=True).to_csv(out_path, index=False)
    print(f"[OVERWRITE] promotions -> {out_path} ({len(promo_df)} valid [{len(rec_idx)} recoverable] + {len(bad_promos)} unrecoverable)")

elif promo_action == "append":
    active_incr_promo = f"FLASH_{RUN_TS[-4:]}"
    promo_path        = f"{SYN_ROOT}/promotions/promotions_incr_{RUN_TS}.csv"
    disc_type         = "percent" if RECOVERABLE_RATE > 0 else "PERCENT"
    promo_incr_rows   = [{
        "promo_code": active_incr_promo, "promo_name": f"Live Demo Flash ({active_incr_promo})",
        "discount_type": disc_type, "discount_value": 18.0, "start_date": "2026-01-01", "end_date": "2027-12-31",
    }]
    if UNRECOVERABLE_RATE > 0:
        promo_incr_rows.append({
            "promo_code": f"BAD_{RUN_TS[-4:]}", "promo_name": "Invalid Negative Promo",
            "discount_type": "FLAT", "discount_value": -25.0, "start_date": "2026-01-01", "end_date": "2027-12-31",
        })
    pd.DataFrame(promo_incr_rows).to_csv(promo_path, index=False)
    print(f"[APPEND]    promotions -> {promo_path} ('{active_incr_promo}', rows={len(promo_incr_rows)})")
else:
    print("[SKIP]      promotions")

# --- 2e. Product Family Map ---
pfm_action = RESOLVED_ACTIONS["product_family_map"]
if pfm_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/product_family_map")
    dept_keywords = {
        "Beverages":       ["juice", "soda", "cola", "water", "beer", "wine", "tea", "coffee", "milk", "ale"],
        "Dairy":           ["cheese", "yogurt", "butter", "cream", "eggs", "margarine"],
        "Produce":         ["apples", "bananas", "oranges", "grapes", "potatoes", "onions", "tomatoes", "lettuce", "peppers", "salad"],
        "Bakery & Grains": ["bread", "bagels", "muffins", "cereal", "pasta", "rice", "oatmeal", "crackers", "cookies", "rolls"],
        "Meat & Seafood":  ["beef", "chicken", "pork", "turkey", "ham", "bacon", "sausage", "salmon", "tuna", "shrimp", "bologna"],
        "Snacks & Sweets": ["chips", "pretzels", "popcorn", "nuts", "candy", "chocolate", "gum", "jelly", "jam", "syrup"],
        "Frozen & Canned": ["soup", "pizza", "waffles", "vegetables", "beans", "corn", "peas", "sauce", "salsa", "pickles"],
        "Health & Beauty": ["shampoo", "soap", "toothpaste", "deodorant", "lotion", "aspirin", "ibuprofen", "vitamins", "bandages"],
        "Household":       ["detergent", "bleach", "towels", "tissue", "bags", "foil", "wrap", "cleaner", "batteries", "bulbs", "napkins"],
    }

    def map_department(family_word):
        w = str(family_word).lower()
        for dept, keywords in dept_keywords.items():
            if w in keywords:
                return dept
        return "General Grocery"

    products_df["product_family"] = products_df["product_name"].astype(str).apply(lambda x: x.strip().split()[-1])
    families = sorted(products_df["product_family"].unique())
    pfm_df = pd.DataFrame({
        "product_family": families,
        "department":     [map_department(f) for f in families],
    })
    rec_idx = random.sample(range(len(pfm_df)), k=target_count(len(pfm_df), RECOVERABLE_RATE))
    for idx in rec_idx:
        pfm_df.at[idx, "department"] = f"  {pfm_df.at[idx, 'department']}  "

    bad_pfm = []
    for i in range(target_count(len(pfm_df), UNRECOVERABLE_RATE)):
        if i % 2 == 0:
            bad_pfm.append({"product_family": f"OrphanFamily{i}", "department": ""})
        else:
            bad_pfm.append({"product_family": "", "department": "General Grocery"})

    out_path = f"{SYN_ROOT}/product_family_map/product_family_map_{RUN_TS}.csv"
    pd.concat([pfm_df, pd.DataFrame(bad_pfm)], ignore_index=True).to_csv(out_path, index=False)
    print(f"[OVERWRITE] product_family_map -> {out_path} ({len(pfm_df)} valid [{len(rec_idx)} recoverable] + {len(bad_pfm)} unrecoverable)")

elif pfm_action == "append":
    pfm_incr_path = f"{SYN_ROOT}/product_family_map/product_family_map_incr_{RUN_TS}.csv"
    dept_val      = "  General Grocery  " if RECOVERABLE_RATE > 0 else "General Grocery"
    pfm_incr_rows = [{"product_family": f"Specialty_{RUN_TS[-4:]}", "department": dept_val}]
    if UNRECOVERABLE_RATE > 0:
        pfm_incr_rows.append({"product_family": f"OrphanIncr_{RUN_TS[-4:]}", "department": ""})
    pd.DataFrame(pfm_incr_rows).to_csv(pfm_incr_path, index=False)
    print(f"[APPEND]    product_family_map -> {pfm_incr_path} (rows={len(pfm_incr_rows)})")
else:
    print("[SKIP]      product_family_map")

# COMMAND ----------

# =========================================================
# 3. Semi-Structured Feed: Order Amendments (JSONL)
# =========================================================
real_customers  = customers_df["customer_id"].dropna().astype(int).tolist()
real_regions    = governed_sales_regions
real_products   = products_df[["product_id", "product_retail_price"]].dropna().to_dict("records")
real_stores     = load_existing_valid_stores(stores_df)
base_promos     = ["WELCOME10", "FESTIVE", "LOYALTY", "SUMMER20", "BULK10", "GOLDVIP", "APPONLY"]
incr_promos     = load_existing_valid_promos(base_promos + ([active_incr_promo] if active_incr_promo else []))
payment_methods = ["CARD", "UPI", "WALLET", "NETBANKING"]

def build_amendment_line(ev_id: str, ord_id: str, ev_time: str, promos: list, kind: str = "clean") -> str:
    if kind == "malformed":
        return f'{{"event_id": "{ev_id}", "order_id": "{ord_id}", "BROKEN_JSON": '

    sampled_prods = random.sample(real_products, k=random.randint(1, 3))
    items = [
        {
            "product_id": str(int(p["product_id"])),
            "qty":        random.randint(1, 4),
            "unit_price": round(float(p["product_retail_price"]), 2),
        }
        for p in sampled_prods
    ]

    if kind == "unrecoverable":
        defect = random.choice(["empty_items", "neg_qty", "missing_order_id"])
        if defect == "empty_items":
            items = []
        elif defect == "neg_qty":
            items[0]["qty"] = -2
        elif defect == "missing_order_id":
            ord_id = ""

    ev = {
        "event_id":         ev_id,
        "event_type":       random.choice(["order_created", "order_amended"]),
        "order_id":         ord_id,
        "customer":         {"id": str(random.choice(real_customers)), "region": random.choice(real_regions)},
        "items":            items,
        "promotion_groups": [random.sample(promos, k=min(2, len(promos)))],
        "payment":          {"method": random.choice(payment_methods)},
        "event_time":       ev_time,
    }

    if kind == "recoverable":
        if random.random() < 0.5:
            return "   " + json.dumps({**ev, "channel": "web"}) + "   "
        return json.dumps(ev)
    else:
        ev["channel"] = random.choice(["web", "mobile_app"])
        return json.dumps(ev)

amend_action = RESOLVED_ACTIONS["order_amendments"]

if amend_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/order_amendments")
    # Acceptance Test Event: 1 header, 2 lines, 3 flattened promos, gross = 320.00
    lines = [
        json.dumps({
            "event_id": "E1001", "event_type": "order_created", "order_id": "O1001",
            "customer": {"id": "C101", "region": "Asia"}, "channel": "web",
            "items": [
                {"product_id": "P10", "qty": 2, "unit_price": 120.0},
                {"product_id": "P20", "qty": 1, "unit_price": 80.0},
            ],
            "promotion_groups": [["WELCOME10"], ["FESTIVE", "LOYALTY"]],
            "payment": {"method": "UPI"},
            "event_time": "2026-11-25T06:00:00Z",
        })
    ]

    total_events = 100
    n_unrec = target_count(total_events, UNRECOVERABLE_RATE)
    n_rec   = target_count(total_events, RECOVERABLE_RATE)
    base_time = datetime(2026, 11, 25, 6, 5, 0)

    for i in range(1, total_events + 1):
        ev_time = (base_time + timedelta(minutes=i * 2)).strftime("%Y-%m-%dT%H:%M:%SZ")
        if n_unrec > 0 and i == 1:
            kind = "malformed"
        elif i <= n_unrec:
            kind = "unrecoverable"
        elif i <= n_unrec + n_rec:
            kind = "recoverable"
        else:
            kind = "clean"
        lines.append(build_amendment_line(f"E{2000 + i}", f"O{2000 + i}", ev_time, base_promos, kind))

    # Inject 2 exact duplicate event_ids for Silver deduplication proof
    lines.append(lines[-1])
    lines.append(lines[-2])

    json_path = f"{SYN_ROOT}/order_amendments/order_amendments_{RUN_TS}.json"
    with open(json_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print(f"[OVERWRITE] order_amendments -> {json_path} ({len(lines)} lines incl. E1001, duplicates, {n_unrec} unrecoverable, {n_rec} recoverable)")

elif amend_action == "append":
    lines = []
    total_events = 30
    n_unrec = target_count(total_events, UNRECOVERABLE_RATE)
    n_rec   = target_count(total_events, RECOVERABLE_RATE)

    for i in range(1, total_events + 1):
        if n_unrec > 0 and i == 1:
            kind = "malformed"
        elif i <= n_unrec:
            kind = "unrecoverable"
        elif i <= n_unrec + n_rec:
            kind = "recoverable"
        else:
            kind = "clean"
        lines.append(
            build_amendment_line(
                f"EVT-AMEND-{RUN_TS}-{i:03d}",
                f"ORD-INCR-{RUN_TS}-{i:03d}",
                datetime.now(timezone.utc).isoformat(),
                incr_promos,
                kind,
            )
        )

    amend_path = f"{SYN_ROOT}/order_amendments/order_amendments_incr_{RUN_TS}.json"
    with open(amend_path, "w", encoding="utf-8") as f:
        f.write("\n".join(lines) + "\n")
    print(f"[APPEND]    order_amendments -> {amend_path} ({len(lines)} lines: {n_unrec} unrecoverable, {n_rec} recoverable)")
else:
    print("[SKIP]      order_amendments")

# COMMAND ----------

# =========================================================
# 4. POS Transactions, Returns & Demo Test Drops
# =========================================================
pos_payments   = ["CARD", "CASH", "UPI", "WALLET"]
pos_channels   = ["IN_STORE", "IN_STORE", "SELF_CHECKOUT", "CURBSIDE"]
return_reasons = ["DAMAGED", "WRONG_ITEM", "EXPIRED", "CUSTOMER_CHANGED_MIND"]
today_utc      = datetime.now(timezone.utc)
today_mdy      = today_utc.strftime("%m/%d/%Y")
stock_mdy      = (today_utc - timedelta(days=4)).strftime("%m/%d/%Y")

def apply_return_quality(rows: list) -> tuple:
    n = len(rows)
    if n == 0:
        return 0, 0
    n_unrec = target_count(n, UNRECOVERABLE_RATE)
    n_rec   = target_count(n, RECOVERABLE_RATE)
    indices = list(range(n))
    random.shuffle(indices)

    for idx in indices[:n_unrec]:
        if idx % 2 == 0:
            rows[idx][3] = -1
        else:
            rows[idx][0] = "INVALID_DATE"

    for idx in indices[n_unrec : n_unrec + n_rec]:
        rows[idx][5] = f" {rows[idx][5].lower()} "

    return n_unrec, n_rec

def sample_returns_from_disk(max_rows: int) -> list:
    existing_ret_tx = set()
    ret_dir = f"{SYN_ROOT}/returns"
    if os.path.exists(ret_dir):
        for fname in os.listdir(ret_dir):
            if fname.endswith(".csv"):
                df_r = pd.read_csv(os.path.join(ret_dir, fname), dtype=str)
                if "transaction_id" in df_r.columns:
                    existing_ret_tx.update(df_r["transaction_id"].dropna().tolist())

    rows = []
    tx_dir = f"{SYN_ROOT}/transactions"
    csv_files = sorted(f for f in os.listdir(tx_dir) if f.endswith(".csv")) if os.path.exists(tx_dir) else []

    for fname in reversed(csv_files):
        df_t = pd.read_csv(os.path.join(tx_dir, fname), dtype=str)
        qty_num = pd.to_numeric(df_t.get("quantity"), errors="coerce")
        dt_val  = pd.to_datetime(df_t.get("transaction_date"), format="%m/%d/%Y", errors="coerce")
        valid   = df_t[
            (qty_num > 0)
            & dt_val.notna()
            & df_t["customer_id"].notna()
            & (df_t["customer_id"] != "")
            & ~df_t["transaction_id"].isin(existing_ret_tx)
        ]
        if not valid.empty:
            sample_n = min(max_rows - len(rows), len(valid))
            for _, r in valid.sample(n=sample_n).iterrows():
                tx_id_str = str(r["transaction_id"])
                existing_ret_tx.add(tx_id_str)
                rows.append([
                    today_mdy,
                    int(float(r["product_id"])),
                    int(float(r["store_id"])),
                    1,
                    tx_id_str,
                    random.choice(return_reasons),
                ])
        if len(rows) >= max_rows:
            break

    while len(rows) < max_rows:
        rows.append([
            today_mdy,
            int(random.choice(real_products)["product_id"]),
            random.choice(real_stores),
            1,
            f"TXN-REF-{RUN_TS}-{len(rows) + 1:04d}",
            random.choice(return_reasons),
        ])
    return rows

# --- 4a. Transactions ---
tx_action = RESOLVED_ACTIONS["transactions"]
linked_returns_from_tx = []

if tx_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/transactions")
    ROWS_PER_YEAR = {2024: 10000, 2025: 12000, 2026: 11000}
    YEAR_RANGES = {
        2024: (datetime(2024, 1, 1), datetime(2024, 12, 31)),
        2025: (datetime(2025, 1, 1), datetime(2025, 12, 31)),
        2026: (datetime(2026, 1, 1), datetime(2026, 12, 3)),
    }
    tx_counter = 100000
    max_valid_date = datetime(2026, 12, 3)

    for year, (start_date, end_date) in YEAR_RANGES.items():
        num_rows  = ROWS_PER_YEAR[year]
        days_span = (end_date - start_date).days
        out_path  = f"{SYN_ROOT}/transactions/MavenMarket_Transactions_{year}_{RUN_TS}.csv"
        n_unrec_tx, n_rec_tx = 0, 0
        dup_candidates = []

        with open(out_path, "w", newline="", encoding="utf-8") as f:
            writer = csv.writer(f)
            writer.writerow([
                "transaction_id", "transaction_date", "stock_date", "product_id",
                "customer_id", "store_id", "quantity", "payment_method", "channel", "promo_code",
            ])

            for i in range(1, num_rows + 1):
                tx_counter += 1
                tx_id       = f"TXN-{year}-{tx_counter}"
                tx_date     = start_date + timedelta(days=random.randint(0, days_span))
                stock_date  = tx_date - timedelta(days=random.randint(1, 7))
                product_id  = int(random.choice(real_products)["product_id"])
                customer_id = random.choice(real_customers)
                store_id    = random.choice(real_stores)
                quantity    = random.randint(1, 6)
                payment     = random.choice(pos_payments)
                channel     = random.choice(pos_channels)
                promo_code  = random.choice(base_promos) if random.random() < 0.25 else ""

                roll = random.random()
                if (UNRECOVERABLE_RATE > 0 and i == 1) or roll < UNRECOVERABLE_RATE:
                    n_unrec_tx += 1
                    defect = random.choice(["neg_qty", "null_customer", "bad_date"])
                    if defect == "neg_qty":
                        quantity = -random.randint(1, 3)
                    elif defect == "null_customer":
                        customer_id = ""
                    elif defect == "bad_date":
                        tx_date = None
                elif (RECOVERABLE_RATE > 0 and i == 2) or roll < (UNRECOVERABLE_RATE + RECOVERABLE_RATE):
                    n_rec_tx += 1
                    promo_code = random.choice(["none", "NULL", "None"])
                else:
                    if len(dup_candidates) < 3:
                        dup_candidates.append([
                            tx_id, tx_date.strftime("%m/%d/%Y"), stock_date.strftime("%m/%d/%Y"),
                            product_id, customer_id, store_id, quantity, payment, channel, promo_code,
                        ])
                    if random.random() < 0.05:
                        ret_date = min(tx_date + timedelta(days=random.randint(1, 14)), max_valid_date)
                        linked_returns_from_tx.append([
                            ret_date.strftime("%m/%d/%Y"),
                            product_id,
                            store_id,
                            random.randint(1, quantity),
                            tx_id,
                            random.choice(return_reasons),
                        ])

                writer.writerow([
                    tx_id,
                    tx_date.strftime("%m/%d/%Y") if tx_date else "INVALID_DATE",
                    stock_date.strftime("%m/%d/%Y"),
                    product_id,
                    customer_id,
                    store_id,
                    quantity,
                    payment,
                    channel,
                    promo_code,
                ])

            # Inject 3 exact duplicate rows per year (9 total) for Silver dedupe & variance proof
            for dup_row in dup_candidates:
                writer.writerow(dup_row)

        print(
            f"[OVERWRITE] transactions {year} -> {out_path} "
            f"({num_rows:,} rows + {len(dup_candidates)} dups: {n_unrec_tx} unrecoverable, {n_rec_tx} recoverable)"
        )

    # Demo Drop 1: Schema Evolution (adds loyalty_tier column when copied to transactions/)
    evo_rows = pd.DataFrame([
        {
            "transaction_id": "TXN-2026-999001", "transaction_date": "12/03/2026", "stock_date": "12/01/2026",
            "product_id": int(real_products[0]["product_id"]), "customer_id": real_customers[0],
            "store_id": real_stores[0], "quantity": 2, "payment_method": "CARD",
            "channel": "IN_STORE", "promo_code": "GOLDVIP", "loyalty_tier": "PLATINUM",
        },
        {
            "transaction_id": "TXN-2026-999002", "transaction_date": "12/03/2026", "stock_date": "12/01/2026",
            "product_id": int(real_products[1]["product_id"]), "customer_id": real_customers[1],
            "store_id": real_stores[1], "quantity": 1, "payment_method": "UPI",
            "channel": "SELF_CHECKOUT", "promo_code": "", "loyalty_tier": "GOLD",
        },
    ])
    evo_rows.to_csv(f"{SYN_ROOT}/test_drops/transactions_schema_evo.csv", index=False)

    # Demo Drop 2: Rescued Data (triggers _rescued_data when copied to kafka_online_orders/)
    rescued_sample = {
        "event_key": "ORD-RESCUE-DEMO",
        "raw_payload": json.dumps({"event_id": "EVT-RESCUE-DEMO", "order_id": "ORD-RESCUE-DEMO", "BROKEN": True}),
        "kafka_topic": "online-orders",
        "kafka_partition": "NOT_AN_INT_PARTITION",
        "kafka_offset": 9999999,
        "kafka_timestamp": "2026-12-15T06:00:00.000Z",
    }
    with open(f"{SYN_ROOT}/test_drops/kafka_rescued_data_demo.json", "w", encoding="utf-8") as f:
        f.write(json.dumps(rescued_sample) + "\n")

    print("[OVERWRITE] Prepared test_drops/transactions_schema_evo.csv & test_drops/kafka_rescued_data_demo.json")

elif tx_action == "append":
    NUM_INCR_TXNS = 100
    n_unrec_tx    = target_count(NUM_INCR_TXNS, UNRECOVERABLE_RATE)
    n_rec_tx      = target_count(NUM_INCR_TXNS, RECOVERABLE_RATE)
    tx_path       = f"{SYN_ROOT}/transactions/MavenMarket_Transactions_incr_{RUN_TS}.csv"

    with open(tx_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow([
            "transaction_id", "transaction_date", "stock_date", "product_id",
            "customer_id", "store_id", "quantity", "payment_method", "channel", "promo_code",
        ])

        for i in range(1, NUM_INCR_TXNS + 1):
            tx_id       = f"TXN-INCR-{RUN_TS}-{i:04d}"
            tx_date_str = today_mdy
            product_id  = int(random.choice(real_products)["product_id"])
            customer_id = random.choice(real_customers)
            store_id    = random.choice(real_stores)
            quantity    = random.randint(1, 5)
            payment     = random.choice(pos_payments)
            channel     = random.choice(pos_channels)
            promo       = random.choice(incr_promos) if random.random() < 0.4 else ""

            if i <= n_unrec_tx:
                defect = ["neg_qty", "null_customer", "bad_date"][i % 3]
                if defect == "neg_qty":
                    quantity = -random.randint(1, 3)
                elif defect == "null_customer":
                    customer_id = ""
                elif defect == "bad_date":
                    tx_date_str = "INVALID_DATE"
            elif i <= n_unrec_tx + n_rec_tx:
                promo = random.choice(["none", "NULL"])
            elif len(linked_returns_from_tx) < 20:
                linked_returns_from_tx.append([today_mdy, product_id, store_id, 1, tx_id, random.choice(return_reasons)])

            writer.writerow([
                tx_id, tx_date_str, stock_mdy, product_id,
                customer_id, store_id, quantity, payment, channel, promo,
            ])

    print(f"[APPEND]    transactions -> {tx_path} ({NUM_INCR_TXNS} rows: {n_unrec_tx} unrecoverable, {n_rec_tx} recoverable)")
else:
    print("[SKIP]      transactions")

# --- 4b. Returns ---
ret_action = RESOLVED_ACTIONS["returns"]
if ret_action == "overwrite":
    clear_folder(f"{SYN_ROOT}/returns")
    returns_rows = linked_returns_from_tx if tx_action == "overwrite" else sample_returns_from_disk(1400)
    ret_unrec, ret_rec = apply_return_quality(returns_rows)
    returns_path = f"{SYN_ROOT}/returns/MavenMarket_Returns_2024_2026_{RUN_TS}.csv"
    with open(returns_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["return_date", "product_id", "store_id", "quantity", "transaction_id", "return_reason"])
        writer.writerows(returns_rows)
    print(f"[OVERWRITE] returns -> {returns_path} ({len(returns_rows):,} rows: {ret_unrec} unrecoverable, {ret_rec} recoverable)")

elif ret_action == "append":
    returns_rows = linked_returns_from_tx if tx_action == "append" else sample_returns_from_disk(20)
    ret_unrec, ret_rec = apply_return_quality(returns_rows)
    returns_path = f"{SYN_ROOT}/returns/MavenMarket_Returns_incr_{RUN_TS}.csv"
    with open(returns_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["return_date", "product_id", "store_id", "quantity", "transaction_id", "return_reason"])
        writer.writerows(returns_rows)
    print(f"[APPEND]    returns -> {returns_path} ({len(returns_rows):,} rows: {ret_unrec} unrecoverable, {ret_rec} recoverable)")
else:
    print("[SKIP]      returns")

# COMMAND ----------

# # Databricks notebook source
# import csv
# import json
# import os
# import random
# from datetime import datetime, timedelta, timezone
# import pandas as pd

# COMMAND ----------


# # =========================================================
# # 1. Widgets, Mode Setup & Base Source CSVs
# # =========================================================
# dbutils.widgets.dropdown("catalog","maven_dev", ["maven_dev", "maven_test", "maven_prod"])
# dbutils.widgets.dropdown("mode","initial",["initial", "incremental"])
# dbutils.widgets.text("unrecoverable_rate", "0.06")
# dbutils.widgets.text("recoverable_rate",   "0.05")

# CATALOG  = dbutils.widgets.get("catalog")
# MODE     = dbutils.widgets.get("mode")
# RAW_ROOT = f"/Volumes/{CATALOG}/landing/raw_files"
# SYN_ROOT = f"/Volumes/{CATALOG}/landing/synthetic_files"
# RUN_TS   = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")

# if MODE == "initial":
#     random.seed(42)  # Reproducible baseline seed

# for folder in [
#     "stores",
#     "regions",
#     "calendar",
#     "returns",
#     "transactions",
#     "promotions",
#     "product_family_map",
#     "order_amendments",
#     "test_drops",
# ]:
#     os.makedirs(f"{SYN_ROOT}/{folder}", exist_ok=True)

# # Read base CSVs from raw_files (untouched originals)
# products_df  = pd.read_csv(f"{RAW_ROOT}/products/MavenMarket_Products.csv")
# customers_df = pd.read_csv(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv")
# regions_df   = pd.read_csv(f"{RAW_ROOT}/regions/MavenMarket_Regions.csv")
# stores_df    = pd.read_csv(f"{RAW_ROOT}/stores/MavenMarket_Stores.csv")

# print(f"[OK] Loaded base source CSVs for catalog '{CATALOG}' | Mode: {MODE.upper()}")

# # COMMAND ----------


# COMMAND ----------



# # =========================================================
# # 2. Dimensions: Stores, Regions, Calendar, Family Map & Promotions
# # =========================================================
# incr_promo_code = f"FLASH_{RUN_TS[-4:]}"

# if MODE == "initial":
#     for folder in ["stores", "regions"]:
#         dbutils.fs.cp(f"{RAW_ROOT}/{folder}", f"{SYN_ROOT}/{folder}", recurse=True)
#         print(f"[OK] Synced {folder} -> {SYN_ROOT}/{folder}")

#     cal_dates = pd.date_range(start="2024-01-01", end="2026-12-31", freq="D")
#     calendar_df = pd.DataFrame({
#         "date":        cal_dates.strftime("%m/%d/%Y"),
#         "year":        cal_dates.year,
#         "quarter":     cal_dates.quarter,
#         "month":       cal_dates.month,
#         "month_name":  cal_dates.strftime("%B"),
#         "day_of_week": cal_dates.strftime("%A"),
#         "is_weekend":  cal_dates.dayofweek >= 5,
#     })
#     calendar_df.to_csv(f"{SYN_ROOT}/calendar/MavenMarket_Calendar_2024_2026.csv", index=False)
#     print(f"[OK] Created MavenMarket_Calendar_2024_2026.csv ({len(calendar_df)} days)")

#     promotions = [
#         ("WELCOME10", "New Member 10% Off",       "PERCENT", 10.0, "2024-01-01", "2027-12-31"),
#         ("FESTIVE",   "Festive Season 15% Off",   "PERCENT", 15.0, "2024-01-01", "2027-12-31"),
#         ("LOYALTY",   "Loyalty Flat $5 Off",      "FLAT",     5.0, "2024-01-01", "2027-12-31"),
#         ("SUMMER20",  "Summer Clearance 20% Off", "PERCENT", 20.0, "2024-06-01", "2027-08-31"),
#         ("BULK10",    "Bulk Buy $10 Off",         "FLAT",    10.0, "2024-01-01", "2027-12-31"),
#         ("GOLDVIP",   "Golden Card 12% Off",      "PERCENT", 12.0, "2024-01-01", "2027-12-31"),
#         ("FLASH5",    "Flash Sale 5% Off",        "PERCENT",  5.0, "2024-01-01", "2027-12-31"),
#         ("FREESHIP",  "Free Shipping Credit",     "FLAT",     3.5, "2024-01-01", "2027-12-31"),
#         ("WEEKEND8",  "Weekend Special 8% Off",   "PERCENT",  8.0, "2024-01-01", "2027-12-31"),
#         ("FAMILY15",  "Family Pack $15 Off",      "FLAT",    15.0, "2024-01-01", "2027-12-31"),
#         ("APPONLY",   "Mobile App 7% Off",        "PERCENT",  7.0, "2024-01-01", "2027-12-31"),
#         ("NEWYEAR25", "New Year 25% Off",         "PERCENT", 25.0, "2024-12-25", "2027-01-15"),
#     ]
#     promo_df = pd.DataFrame(
#         promotions,
#         columns=["promo_code", "promo_name", "discount_type", "discount_value", "start_date", "end_date"],
#     )
#     promo_df.to_csv(f"{SYN_ROOT}/promotions/promotions.csv", index=False)
#     print(f"[OK] Created promotions.csv ({len(promo_df)} rows)")

#     dept_keywords = {
#         "Beverages":       ["juice", "soda", "cola", "water", "beer", "wine", "tea", "coffee", "milk", "ale"],
#         "Dairy":           ["cheese", "yogurt", "butter", "cream", "eggs", "margarine"],
#         "Produce":         ["apples", "bananas", "oranges", "grapes", "potatoes", "onions", "tomatoes", "lettuce", "peppers", "salad"],
#         "Bakery & Grains": ["bread", "bagels", "muffins", "cereal", "pasta", "rice", "oatmeal", "crackers", "cookies", "rolls"],
#         "Meat & Seafood":  ["beef", "chicken", "pork", "turkey", "ham", "bacon", "sausage", "salmon", "tuna", "shrimp", "bologna"],
#         "Snacks & Sweets": ["chips", "pretzels", "popcorn", "nuts", "candy", "chocolate", "gum", "jelly", "jam", "syrup"],
#         "Frozen & Canned": ["soup", "pizza", "waffles", "vegetables", "beans", "corn", "peas", "sauce", "salsa", "pickles"],
#         "Health & Beauty": ["shampoo", "soap", "toothpaste", "deodorant", "lotion", "aspirin", "ibuprofen", "vitamins", "bandages"],
#         "Household":       ["detergent", "bleach", "towels", "tissue", "bags", "foil", "wrap", "cleaner", "batteries", "bulbs", "napkins"],
#     }

#     def map_department(family_word):
#         w = str(family_word).lower()
#         for dept, keywords in dept_keywords.items():
#             if w in keywords:
#                 return dept
#         return "General Grocery"

#     products_df["product_family"] = products_df["product_name"].astype(str).apply(lambda x: x.strip().split()[-1])
#     families = sorted(products_df["product_family"].unique())
#     family_map_df = pd.DataFrame({
#         "product_family": families,
#         "department":     [map_department(f) for f in families],
#     })
#     family_map_df.to_csv(f"{SYN_ROOT}/product_family_map/product_family_map.csv", index=False)
#     print(f"[OK] Created product_family_map.csv ({len(family_map_df)} families)")

# else:
#     promo_path = f"{SYN_ROOT}/promotions/promotions_incr_{RUN_TS}.csv"
#     pd.DataFrame([{
#         "promo_code":     incr_promo_code,
#         "promo_name":     f"Live Demo Flash Promo ({incr_promo_code})",
#         "discount_type":  "PERCENT",
#         "discount_value": 18.0,
#         "start_date":     "2026-01-01",
#         "end_date":       "2027-12-31",
#     }]).to_csv(promo_path, index=False)
#     print(f"[OK] Incremental promotion -> {promo_path} (1 row: {incr_promo_code})")

# # COMMAND ----------

# # =========================================================
# # 3. Semi-Structured Feed: Order Amendments (JSONL)
# # =========================================================
# real_customers  = customers_df["customer_id"].dropna().astype(int).tolist()
# real_regions    = regions_df["sales_region"].dropna().unique().tolist()
# real_products   = products_df[["product_id", "product_retail_price"]].dropna().to_dict("records")
# real_stores     = stores_df["store_id"].dropna().astype(int).tolist()
# base_promos     = ["WELCOME10", "FESTIVE", "LOYALTY", "SUMMER20", "BULK10", "GOLDVIP", "APPONLY"]
# payment_methods = ["CARD", "UPI", "WALLET", "NETBANKING"]

# events = []

# if MODE == "initial":
#     # (A) Acceptance Test Event (1 header, 2 lines, 3 promos, gross = 320)
#     events.append({
#         "event_id": "E1001",
#         "event_type": "order_created",
#         "order_id": "O1001",
#         "customer": {"id": "C101", "region": "Asia"},
#         "items": [
#             {"product_id": "P10", "qty": 2, "unit_price": 120.0},
#             {"product_id": "P20", "qty": 1, "unit_price": 80.0},
#         ],
#         "promotion_groups": [["WELCOME10"], ["FESTIVE", "LOYALTY"]],
#         "payment": {"method": "UPI"},
#         "event_time": "2026-11-25T06:00:00Z",
#     })

#     # (B) 50 Realistic Amendments
#     base_time = datetime(2026, 11, 25, 6, 5, 0)
#     for i in range(1, 51):
#         sampled_prods = random.sample(real_products, k=random.randint(1, 4))
#         items = [
#             {
#                 "product_id": str(int(p["product_id"])),
#                 "qty":        random.randint(1, 5),
#                 "unit_price": round(float(p["product_retail_price"]), 2),
#             }
#             for p in sampled_prods
#         ]
#         p_groups = [random.sample(base_promos, k=random.randint(1, 2)) for _ in range(random.randint(1, 2))]
#         ev_time  = (base_time + timedelta(minutes=i * 2)).strftime("%Y-%m-%dT%H:%M:%SZ")

#         event = {
#             "event_id":         f"E{2000 + i}",
#             "event_type":       random.choice(["order_amended", "order_amended", "order_cancelled"]),
#             "order_id":         f"O{2000 + i}",
#             "customer":         {"id": str(random.choice(real_customers)), "region": random.choice(real_regions)},
#             "items":            items,
#             "promotion_groups": p_groups,
#             "payment":          {"method": random.choice(payment_methods)},
#             "event_time":       ev_time,
#         }
#         if i > 45:
#             event["channel"] = random.choice(["web", "mobile_app"])
#         events.append(event)

#     # (C) Edge-Case / Defect Events for Quarantine Testing
#     events.append(events[1].copy())  # Duplicate event_id
#     events.append({                  # Empty items array
#         "event_id": "E9001", "event_type": "order_amended", "order_id": "O9001",
#         "customer": {"id": str(real_customers[0]), "region": real_regions[0]},
#         "items": [], "promotion_groups": [[]], "payment": {"method": "CARD"},
#         "event_time": "2026-11-25T08:00:00Z",
#     })
#     events.append({                  # Invalid quantity (qty <= 0)
#         "event_id": "E9002", "event_type": "order_amended", "order_id": "O9002",
#         "customer": {"id": str(real_customers[1]), "region": real_regions[0]},
#         "items": [{"product_id": str(int(real_products[0]["product_id"])), "qty": -2, "unit_price": 10.0}],
#         "promotion_groups": [["WELCOME10"]], "payment": {"method": "UPI"},
#         "event_time": "2026-11-25T08:05:00Z",
#     })

#     json_path = f"{SYN_ROOT}/order_amendments/order_amendments_20261125.json"
#     with open(json_path, "w", encoding="utf-8") as f:
#         for ev in events:
#             f.write(json.dumps(ev) + "\n")
#         f.write('{"event_id": "E9999", "order_id": "O9999", "BROKEN_JSON": \n')

#     print(f"[OK] Created order_amendments_20261125.json ({len(events) + 1} lines)")

# else:
#     for i in range(1, 11):
#         sampled_prods = random.sample(real_products, k=random.randint(1, 3))
#         items = [
#             {
#                 "product_id": str(int(p["product_id"])),
#                 "qty":        random.randint(1, 4),
#                 "unit_price": round(float(p["product_retail_price"]), 2),
#             }
#             for p in sampled_prods
#         ]
#         events.append({
#             "event_id":         f"EVT-AMEND-{RUN_TS}-{i:03d}",
#             "event_type":       random.choice(["order_created", "order_amended"]),
#             "order_id":         f"ORD-INCR-{RUN_TS}-{i:03d}",
#             "customer":         {"id": str(random.choice(real_customers)), "region": random.choice(real_regions)},
#             "channel":          random.choice(["web", "mobile_app"]),
#             "items":            items,
#             "promotion_groups": [[incr_promo_code], ["LOYALTY"]],
#             "payment":          {"method": random.choice(payment_methods)},
#             "event_time":       datetime.now(timezone.utc).isoformat(),
#         })

#     # Inject 1 empty-items defect to verify incremental quarantine routing
#     events.append({
#         "event_id":         f"EVT-AMEND-{RUN_TS}-BAD",
#         "event_type":       "order_amended",
#         "order_id":         f"ORD-INCR-{RUN_TS}-BAD",
#         "customer":         {"id": str(real_customers[0]), "region": real_regions[0]},
#         "channel":          "web",
#         "items":            [],
#         "promotion_groups": [[]],
#         "payment":          {"method": "UPI"},
#         "event_time":       datetime.now(timezone.utc).isoformat(),
#     })

#     amend_path = f"{SYN_ROOT}/order_amendments/order_amendments_incr_{RUN_TS}.json"
#     with open(amend_path, "w", encoding="utf-8") as f:
#         for ev in events:
#             f.write(json.dumps(ev) + "\n")

#     print(f"[OK] Incremental amendments -> {amend_path} ({len(events)} lines, incl. 1 DQ defect)")

# # COMMAND ----------

# # =========================================================
# # 4. POS Transactions, Returns & Schema Evolution Drops
# # =========================================================
# pos_payments   = ["CARD", "CASH", "UPI", "WALLET"]
# pos_channels   = ["IN_STORE", "IN_STORE", "SELF_CHECKOUT", "CURBSIDE"]
# return_reasons = ["DAMAGED", "WRONG_ITEM", "EXPIRED", "CUSTOMER_CHANGED_MIND"]

# if MODE == "initial":
#     ROWS_PER_YEAR = {2024: 10000, 2025: 12000, 2026: 11000}
#     YEAR_RANGES = {
#         2024: (datetime(2024, 1, 1), datetime(2024, 12, 31)),
#         2025: (datetime(2025, 1, 1), datetime(2025, 12, 31)),
#         2026: (datetime(2026, 1, 1), datetime(2026, 12, 3)),
#     }
#     tx_counter = 100000
#     returns_rows = []
#     max_valid_date = datetime(2026, 12, 3)

#     for year, (start_date, end_date) in YEAR_RANGES.items():
#         num_rows  = ROWS_PER_YEAR[year]
#         days_span = (end_date - start_date).days
#         out_path  = f"{SYN_ROOT}/transactions/MavenMarket_Transactions_{year}.csv"

#         with open(out_path, "w", newline="", encoding="utf-8") as f:
#             writer = csv.writer(f)
#             writer.writerow([
#                 "transaction_id", "transaction_date", "stock_date", "product_id",
#                 "customer_id", "store_id", "quantity", "payment_method", "channel", "promo_code",
#             ])

#             for _ in range(num_rows):
#                 tx_counter += 1
#                 tx_id       = f"TXN-{year}-{tx_counter}"
#                 tx_date     = start_date + timedelta(days=random.randint(0, days_span))
#                 stock_date  = tx_date - timedelta(days=random.randint(1, 7))
#                 product_id  = int(random.choice(real_products)["product_id"])
#                 customer_id = random.choice(real_customers)
#                 store_id    = random.choice(real_stores)
#                 quantity    = random.randint(1, 6)
#                 payment     = random.choice(pos_payments)
#                 channel     = random.choice(pos_channels)
#                 promo_code  = random.choice(base_promos) if random.random() < 0.25 else ""

#                 if random.random() < 0.05:
#                     defect = random.choice(["neg_qty", "null_customer", "bad_date"])
#                     if defect == "neg_qty":
#                         quantity = -random.randint(1, 3)
#                     elif defect == "null_customer":
#                         customer_id = ""
#                     elif defect == "bad_date":
#                         tx_date = None
#                 elif random.random() < 0.04:
#                     ret_date = min(tx_date + timedelta(days=random.randint(1, 14)), max_valid_date)
#                     returns_rows.append([
#                         ret_date.strftime("%m/%d/%Y"),
#                         product_id,
#                         store_id,
#                         random.randint(1, quantity),
#                         tx_id,
#                         random.choice(return_reasons),
#                     ])

#                 writer.writerow([
#                     tx_id,
#                     tx_date.strftime("%m/%d/%Y") if tx_date else "INVALID_DATE",
#                     stock_date.strftime("%m/%d/%Y"),
#                     product_id,
#                     customer_id,
#                     store_id,
#                     quantity,
#                     payment,
#                     channel,
#                     promo_code,
#                 ])

#         print(f"[OK] Created MavenMarket_Transactions_{year}.csv ({num_rows:,} rows)")

#     returns_path = f"{SYN_ROOT}/returns/MavenMarket_Returns_2024_2026.csv"
#     with open(returns_path, "w", newline="", encoding="utf-8") as f:
#         writer = csv.writer(f)
#         writer.writerow(["return_date", "product_id", "store_id", "quantity", "transaction_id", "return_reason"])
#         writer.writerows(returns_rows)
#     print(f"[OK] Created MavenMarket_Returns_2024_2026.csv ({len(returns_rows):,} rows)")

#     evo_rows = pd.DataFrame([
#         {
#             "transaction_id": "TXN-2026-999001", "transaction_date": "12/03/2026", "stock_date": "12/01/2026",
#             "product_id": int(real_products[0]["product_id"]), "customer_id": real_customers[0],
#             "store_id": real_stores[0], "quantity": 2, "payment_method": "CARD",
#             "channel": "IN_STORE", "promo_code": "GOLDVIP", "loyalty_tier": "PLATINUM",
#         },
#         {
#             "transaction_id": "TXN-2026-999002", "transaction_date": "12/03/2026", "stock_date": "12/01/2026",
#             "product_id": int(real_products[1]["product_id"]), "customer_id": real_customers[1],
#             "store_id": real_stores[1], "quantity": 1, "payment_method": "UPI",
#             "channel": "SELF_CHECKOUT", "promo_code": "", "loyalty_tier": "GOLD",
#         },
#     ])
#     evo_rows.to_csv(f"{SYN_ROOT}/test_drops/transactions_schema_evo.csv", index=False)
#     print("[OK] Created test_drops/transactions_schema_evo.csv")

# else:
#     NUM_INCR_TXNS = 50
#     tx_path       = f"{SYN_ROOT}/transactions/MavenMarket_Transactions_incr_{RUN_TS}.csv"
#     returns_path  = f"{SYN_ROOT}/returns/MavenMarket_Returns_incr_{RUN_TS}.csv"
#     promo_choices = ["WELCOME10", "FESTIVE", "GOLDVIP", incr_promo_code]
#     returns_rows  = []

#     with open(tx_path, "w", newline="", encoding="utf-8") as f:
#         writer = csv.writer(f)
#         writer.writerow([
#             "transaction_id", "transaction_date", "stock_date", "product_id",
#             "customer_id", "store_id", "quantity", "payment_method", "channel", "promo_code",
#         ])

#         for i in range(1, NUM_INCR_TXNS + 1):
#             tx_id       = f"TXN-INCR-{RUN_TS}-{i:04d}"
#             product_id  = int(random.choice(real_products)["product_id"])
#             customer_id = random.choice(real_customers)
#             store_id    = random.choice(real_stores)
#             quantity    = random.randint(1, 5)
#             payment     = random.choice(pos_payments)
#             channel     = random.choice(pos_channels)
#             promo       = random.choice(promo_choices) if random.random() < 0.4 else ""

#             if i == NUM_INCR_TXNS - 1:
#                 quantity = -2
#             elif i == NUM_INCR_TXNS:
#                 customer_id = ""
#             elif i <= 5:
#                 returns_rows.append([
#                     "12/09/2026", product_id, store_id, 1, tx_id, random.choice(return_reasons),
#                 ])

#             writer.writerow([
#                 tx_id, "12/09/2026", "12/05/2026", product_id,
#                 customer_id, store_id, quantity, payment, channel, promo,
#             ])

#     with open(returns_path, "w", newline="", encoding="utf-8") as f:
#         writer = csv.writer(f)
#         writer.writerow(["return_date", "product_id", "store_id", "quantity", "transaction_id", "return_reason"])
#         writer.writerows(returns_rows)

#     print(f"[OK] Incremental transactions -> {tx_path} ({NUM_INCR_TXNS} rows, incl. 2 DQ defects)")
#     print(f"[OK] Incremental returns      -> {returns_path} ({len(returns_rows)} rows)")

# COMMAND ----------

# import csv
# import json
# import os
# import random
# from datetime import datetime, timedelta
# import pandas as pd

# # Fixed seed so synthetic data is repeatable
# random.seed(42)

# RAW_ROOT = "/Volumes/maven_dev/landing/raw_files"
# SYN_ROOT = "/Volumes/maven_dev/landing/synthetic_files"

# # Ensure all synthetic output folders exist
# for folder in [
#     "stores",
#     "regions",
#     "calendar",
#     "returns",
#     "transactions",
#     "promotions",
#     "product_family_map",
#     "order_amendments",
#     "test_drops",
# ]:
#     os.makedirs(f"{SYN_ROOT}/{folder}", exist_ok=True)

# # =========================================================
# # 0. Copy Timeless Direct-Read Dimensions (raw -> synthetic)
# # =========================================================
# for folder in ["stores", "regions"]:
#     dbutils.fs.cp(f"{RAW_ROOT}/{folder}", f"{SYN_ROOT}/{folder}", recurse=True)
#     print(f"[OK] Synced {folder} -> {SYN_ROOT}/{folder}")

# # Read base CSVs from raw_files (untouched originals)
# products_df  = pd.read_csv(f"{RAW_ROOT}/products/MavenMarket_Products.csv")
# customers_df = pd.read_csv(f"{RAW_ROOT}/customers/MavenMarket_Customers.csv")
# regions_df   = pd.read_csv(f"{RAW_ROOT}/regions/MavenMarket_Regions.csv")
# stores_df    = pd.read_csv(f"{RAW_ROOT}/stores/MavenMarket_Stores.csv")

# # =========================================================
# # 1. Generate calendar.csv (Full 2024-01-01 to 2026-12-31)
# # =========================================================
# cal_dates = pd.date_range(start="2024-01-01", end="2026-12-31", freq="D")
# calendar_df = pd.DataFrame({
#     "date": cal_dates.strftime("%m/%d/%Y"),
#     "year": cal_dates.year,
#     "quarter": cal_dates.quarter,
#     "month": cal_dates.month,
#     "month_name": cal_dates.strftime("%B"),
#     "day_of_week": cal_dates.strftime("%A"),
#     "is_weekend": cal_dates.dayofweek >= 5,
# })
# calendar_df.to_csv(f"{SYN_ROOT}/calendar/MavenMarket_Calendar_2024_2026.csv", index=False)
# print(f"[OK] Created MavenMarket_Calendar_2024_2026.csv ({len(calendar_df)} days)")

# # =========================================================
# # 2. Generate promotions.csv (12 promo codes)
# # =========================================================
# promotions = [
#     ("WELCOME10", "New Member 10% Off", "PERCENT", 10.0, "2024-01-01", "2027-12-31"),
#     ("FESTIVE",   "Festive Season 15% Off", "PERCENT", 15.0, "2024-01-01", "2027-12-31"),
#     ("LOYALTY",   "Loyalty Flat $5 Off", "FLAT", 5.0, "2024-01-01", "2027-12-31"),
#     ("SUMMER20",  "Summer Clearance 20% Off", "PERCENT", 20.0, "2024-06-01", "2027-08-31"),
#     ("BULK10",    "Bulk Buy $10 Off", "FLAT", 10.0, "2024-01-01", "2027-12-31"),
#     ("GOLDVIP",   "Golden Card 12% Off", "PERCENT", 12.0, "2024-01-01", "2027-12-31"),
#     ("FLASH5",    "Flash Sale 5% Off", "PERCENT", 5.0, "2024-01-01", "2027-12-31"),
#     ("FREESHIP",  "Free Shipping Credit", "FLAT", 3.5, "2024-01-01", "2027-12-31"),
#     ("WEEKEND8",  "Weekend Special 8% Off", "PERCENT", 8.0, "2024-01-01", "2027-12-31"),
#     ("FAMILY15",  "Family Pack $15 Off", "FLAT", 15.0, "2024-01-01", "2027-12-31"),
#     ("APPONLY",   "Mobile App 7% Off", "PERCENT", 7.0, "2024-01-01", "2027-12-31"),
#     ("NEWYEAR25", "New Year 25% Off", "PERCENT", 25.0, "2024-12-25", "2027-01-15"),
# ]
# promo_df = pd.DataFrame(
#     promotions,
#     columns=["promo_code", "promo_name", "discount_type", "discount_value", "start_date", "end_date"]
# )
# promo_df.to_csv(f"{SYN_ROOT}/promotions/promotions.csv", index=False)
# print(f"[OK] Created promotions.csv ({len(promo_df)} rows)")

# # =========================================================
# # 3. Generate product_family_map.csv (for Profit by Category)
# # =========================================================
# dept_keywords = {
#     "Beverages":       ["juice", "soda", "cola", "water", "beer", "wine", "tea", "coffee", "milk", "ale"],
#     "Dairy":           ["cheese", "yogurt", "butter", "cream", "eggs", "margarine"],
#     "Produce":         ["apples", "bananas", "oranges", "grapes", "potatoes", "onions", "tomatoes", "lettuce", "peppers", "salad"],
#     "Bakery & Grains": ["bread", "bagels", "muffins", "cereal", "pasta", "rice", "oatmeal", "crackers", "cookies", "rolls"],
#     "Meat & Seafood":  ["beef", "chicken", "pork", "turkey", "ham", "bacon", "sausage", "salmon", "tuna", "shrimp", "bologna"],
#     "Snacks & Sweets": ["chips", "pretzels", "popcorn", "nuts", "candy", "chocolate", "gum", "jelly", "jam", "syrup"],
#     "Frozen & Canned": ["soup", "pizza", "waffles", "vegetables", "beans", "corn", "peas", "sauce", "salsa", "pickles"],
#     "Health & Beauty": ["shampoo", "soap", "toothpaste", "deodorant", "lotion", "aspirin", "ibuprofen", "vitamins", "bandages"],
#     "Household":       ["detergent", "bleach", "towels", "tissue", "bags", "foil", "wrap", "cleaner", "batteries", "bulbs", "napkins"],
# }

# def map_department(family_word):
#     w = str(family_word).lower()
#     for dept, keywords in dept_keywords.items():
#         if w in keywords:
#             return dept
#     return "General Grocery"

# products_df["product_family"] = products_df["product_name"].astype(str).apply(lambda x: x.strip().split()[-1])
# families = sorted(products_df["product_family"].unique())
# family_map_df = pd.DataFrame({
#     "product_family": families,
#     "department": [map_department(f) for f in families]
# })
# family_map_df.to_csv(f"{SYN_ROOT}/product_family_map/product_family_map.csv", index=False)
# print(f"[OK] Created product_family_map.csv ({len(family_map_df)} families)")

# # =========================================================
# # 4. Generate order_amendments_20261125.json (Batch JSON feed)
# # =========================================================
# real_customers  = customers_df["customer_id"].dropna().astype(int).tolist()
# real_regions    = regions_df["sales_region"].dropna().unique().tolist()
# real_products   = products_df[["product_id", "product_retail_price"]].dropna().to_dict("records")
# real_stores     = stores_df["store_id"].dropna().astype(int).tolist()
# promo_codes     = promo_df["promo_code"].tolist()
# payment_methods = ["CARD", "UPI", "WALLET", "NETBANKING"]

# events = []

# # (A) Exact Section T Acceptance Test Event (1 header, 2 lines, 3 promos, gross = 320)
# events.append({
#     "event_id": "E1001",
#     "event_type": "order_created",
#     "order_id": "O1001",
#     "customer": {"id": "C101", "region": "Asia"},
#     "items": [
#         {"product_id": "P10", "qty": 2, "unit_price": 120.0},
#         {"product_id": "P20", "qty": 1, "unit_price": 80.0}
#     ],
#     "promotion_groups": [["WELCOME10"], ["FESTIVE", "LOYALTY"]],
#     "payment": {"method": "UPI"},
#     "event_time": "2026-11-25T06:00:00Z"
# })

# # (B) 50 Realistic Amendments using real IDs, prices, and regions
# base_time = datetime(2026, 11, 25, 6, 5, 0)
# for i in range(1, 51):
#     sampled_prods = random.sample(real_products, k=random.randint(1, 4))
#     items = [
#         {
#             "product_id": str(int(p["product_id"])),
#             "qty": random.randint(1, 5),
#             "unit_price": round(float(p["product_retail_price"]), 2)
#         }
#         for p in sampled_prods
#     ]
#     p_groups = [random.sample(promo_codes, k=random.randint(1, 2)) for _ in range(random.randint(1, 2))]
#     ev_time  = (base_time + timedelta(minutes=i * 2)).strftime("%Y-%m-%dT%H:%M:%SZ")

#     event = {
#         "event_id": f"E{2000 + i}",
#         "event_type": random.choice(["order_amended", "order_amended", "order_cancelled"]),
#         "order_id": f"O{2000 + i}",
#         "customer": {"id": str(random.choice(real_customers)), "region": random.choice(real_regions)},
#         "items": items,
#         "promotion_groups": p_groups,
#         "payment": {"method": random.choice(payment_methods)},
#         "event_time": ev_time
#     }
#     if i > 45:
#         event["channel"] = random.choice(["web", "mobile_app"])  # Additive v2 field
#     events.append(event)

# # (C) Edge-Case / Defect Events for Quarantine Testing
# events.append(events[1].copy())  # Duplicate event_id
# events.append({                  # Empty items array
#     "event_id": "E9001", "event_type": "order_amended", "order_id": "O9001",
#     "customer": {"id": str(real_customers[0]), "region": real_regions[0]},
#     "items": [], "promotion_groups": [[]], "payment": {"method": "CARD"},
#     "event_time": "2026-11-25T08:00:00Z"
# })
# events.append({                  # Invalid quantity (qty <= 0)
#     "event_id": "E9002", "event_type": "order_amended", "order_id": "O9002",
#     "customer": {"id": str(real_customers[1]), "region": real_regions[0]},
#     "items": [{"product_id": str(int(real_products[0]["product_id"])), "qty": -2, "unit_price": 10.0}],
#     "promotion_groups": [["WELCOME10"]], "payment": {"method": "UPI"},
#     "event_time": "2026-11-25T08:05:00Z"
# })

# json_path = f"{SYN_ROOT}/order_amendments/order_amendments_20261125.json"
# with open(json_path, "w") as f:
#     for ev in events:
#         f.write(json.dumps(ev) + "\n")
#     f.write('{"event_id": "E9999", "order_id": "O9999", "BROKEN_JSON": \n')  # Malformed JSON

# print(f"[OK] Created order_amendments_20261125.json ({len(events) + 1} lines)")

# # =========================================================
# # 5. Generate Enriched 2024–2026 POS Transactions & Aligned Returns
# # =========================================================
# ROWS_PER_YEAR = {2024: 10000, 2025: 12000, 2026: 11000}
# YEAR_RANGES = {
#     2024: (datetime(2024, 1, 1), datetime(2024, 12, 31)),
#     2025: (datetime(2025, 1, 1), datetime(2025, 12, 31)),
#     2026: (datetime(2026, 1, 1), datetime(2026, 12, 3)),
# }
# pos_payments   = ["CARD", "CASH", "UPI", "WALLET"]
# pos_channels   = ["IN_STORE", "IN_STORE", "SELF_CHECKOUT", "CURBSIDE"]
# return_reasons = ["DAMAGED", "WRONG_ITEM", "EXPIRED", "CUSTOMER_CHANGED_MIND"]

# tx_counter = 100000
# returns_rows = []
# max_valid_date = datetime(2026, 12, 3)

# for year, (start_date, end_date) in YEAR_RANGES.items():
#     num_rows  = ROWS_PER_YEAR[year]
#     days_span = (end_date - start_date).days
#     out_path  = f"{SYN_ROOT}/transactions/MavenMarket_Transactions_{year}.csv"

#     with open(out_path, "w", newline="", encoding="utf-8") as f:
#         writer = csv.writer(f)
#         writer.writerow([
#             "transaction_id",
#             "transaction_date",
#             "stock_date",
#             "product_id",
#             "customer_id",
#             "store_id",
#             "quantity",
#             "payment_method",
#             "channel",
#             "promo_code",
#         ])

#         for _ in range(num_rows):
#             tx_counter += 1
#             tx_id       = f"TXN-{year}-{tx_counter}"
#             tx_date     = start_date + timedelta(days=random.randint(0, days_span))
#             stock_date  = tx_date - timedelta(days=random.randint(1, 7))
#             product_id  = int(random.choice(real_products)["product_id"])
#             customer_id = random.choice(real_customers)
#             store_id    = random.choice(real_stores)
#             quantity    = random.randint(1, 6)
#             payment     = random.choice(pos_payments)
#             channel     = random.choice(pos_channels)
#             promo_code  = random.choice(promo_codes) if random.random() < 0.25 else ""

#             is_defect = random.random() < 0.05
#             if is_defect:
#                 defect = random.choice(["neg_qty", "null_customer", "bad_date"])
#                 if defect == "neg_qty":
#                     quantity = -random.randint(1, 3)
#                 elif defect == "null_customer":
#                     customer_id = ""
#                 elif defect == "bad_date":
#                     tx_date = None
#             else:
#                 # ~4% of valid transactions result in a return 1-14 days later
#                 if random.random() < 0.04:
#                     ret_date = min(tx_date + timedelta(days=random.randint(1, 14)), max_valid_date)
#                     returns_rows.append([
#                         ret_date.strftime("%m/%d/%Y"),
#                         product_id,
#                         store_id,
#                         random.randint(1, quantity),
#                         tx_id,
#                         random.choice(return_reasons),
#                     ])

#             writer.writerow([
#                 tx_id,
#                 tx_date.strftime("%m/%d/%Y") if tx_date else "INVALID_DATE",
#                 stock_date.strftime("%m/%d/%Y"),
#                 product_id,
#                 customer_id,
#                 store_id,
#                 quantity,
#                 payment,
#                 channel,
#                 promo_code,
#             ])

#     print(f"[OK] Created MavenMarket_Transactions_{year}.csv ({num_rows:,} rows)")

# # Write aligned 2024-2026 returns
# returns_path = f"{SYN_ROOT}/returns/MavenMarket_Returns_2024_2026.csv"
# with open(returns_path, "w", newline="", encoding="utf-8") as f:
#     writer = csv.writer(f)
#     writer.writerow(["return_date", "product_id", "store_id", "quantity", "transaction_id", "return_reason"])
#     writer.writerows(returns_rows)
# print(f"[OK] Created MavenMarket_Returns_2024_2026.csv ({len(returns_rows):,} rows)")

# # =========================================================
# # 6. Generate test_drops/transactions_schema_evo.csv (2026 + new column)
# # =========================================================
# evo_rows = pd.DataFrame([
#     {
#         "transaction_id": "TXN-2026-999001",
#         "transaction_date": "12/03/2026",
#         "stock_date": "12/01/2026",
#         "product_id": int(real_products[0]["product_id"]),
#         "customer_id": real_customers[0],
#         "store_id": real_stores[0],
#         "quantity": 2,
#         "payment_method": "CARD",
#         "channel": "IN_STORE",
#         "promo_code": "GOLDVIP",
#         "loyalty_tier": "PLATINUM",  # New schema-evolution column
#     },
#     {
#         "transaction_id": "TXN-2026-999002",
#         "transaction_date": "12/03/2026",
#         "stock_date": "12/01/2026",
#         "product_id": int(real_products[1]["product_id"]),
#         "customer_id": real_customers[1],
#         "store_id": real_stores[1],
#         "quantity": 1,
#         "payment_method": "UPI",
#         "channel": "SELF_CHECKOUT",
#         "promo_code": "",
#         "loyalty_tier": "GOLD",      # New schema-evolution column
#     },
# ])
# evo_rows.to_csv(f"{SYN_ROOT}/test_drops/transactions_schema_evo.csv", index=False)
# print("[OK] Created test_drops/transactions_schema_evo.csv")