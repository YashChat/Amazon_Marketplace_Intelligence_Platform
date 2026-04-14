"""
AAI-590 Capstone — Footwear Market Intelligence
Data Collection Pipeline

Collects:
  - Google Trends weekly interest for 35 keywords across 7 categories
  - Amazon search results via Rainforest API
  - BSR + monthly sales enrichment via Keepa API

Pipeline is idempotent: detects existing files in ./data/raw/ and
skips any step whose outputs already exist. Drop CSVs into that
folder (e.g. from Google Drive) and the script will resume from
wherever the data is missing.
"""

import os
import sys
import glob
import time
import json
import random
import re
from datetime import datetime
from pathlib import Path

import pandas as pd
import requests
from bs4 import BeautifulSoup
from dotenv import load_dotenv
from pytrends.request import TrendReq

# ─────────────────────────────────────────────────────────────────────
# CONFIG
# ─────────────────────────────────────────────────────────────────────

load_dotenv()

RAINFOREST_API_KEY = os.getenv("RAINFOREST_API_KEY")

PROJECT_ROOT = Path(__file__).resolve().parent
OUTPUT_DIR = PROJECT_ROOT / "data" / "raw"
OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

TIMESTAMP = datetime.now().strftime("%Y%m%d")

KEYWORD_STATE_FILE = OUTPUT_DIR / "keyword_state.json"

# 7 categories × 5 keywords — women's footwear (defaults)
_DEFAULT_KEYWORDS = {
    "sandals": [
        "women's sandals arch support",
        "women's flat sandals dressy",
        "women's strappy sandals",
        "women's platform sandals",
        "women's orthopedic sandals",
    ],
    "flip_flops": [
        "women's flip flops comfortable",
        "women's flip flops arch support",
        "dressy flip flops for women",
        "memory foam flip flops women",
        "orthopedic flip flops women",
    ],
    "boots": [
        "women's ankle boots",
        "women's Chelsea boots",
        "women's block heel boots",
        "women's western boots",
        "women's casual boots",
    ],
    "heels": [
        "women's block heels",
        "women's kitten heels",
        "women's heels for wedding",
        "women's low heels comfortable",
        "women's dress shoes heels",
    ],
    "flats": [
        "women's ballet flats",
        "women's flat shoes comfortable",
        "women's pointed toe flats",
        "women's dressy flats",
        "women's slip on flats",
    ],
    "mules": [
        "women's mules shoes",
        "women's slide sandals",
        "women's square toe mules",
        "women's leather mules",
        "women's backless shoes",
    ],
    "loafers": [
        "women's loafers",
        "women's platform loafers",
        "women's slip on loafers",
        "women's leather loafers",
        "women's loafers casual",
    ],
}

_DEFAULT_PRIORITY_KEYWORDS = [
    "women's loafers",
    "women's ankle boots",
    "women's ballet flats",
    "women's platform sandals",
    "women's block heels",
    "women's slide sandals",
    "women's flip flops arch support",
]

_DEFAULT_MAX_PAGES = 2  # standard keywords; priority keywords get 3


def _load_keyword_state():
    """
    Load KEYWORDS / PRIORITY_KEYWORDS / MAX_PAGES from keyword_state.json
    if present, otherwise return the hardcoded defaults. Matches the
    schema written by the notebook's save_keyword_state().
    """
    if KEYWORD_STATE_FILE.exists():
        try:
            with open(KEYWORD_STATE_FILE) as f:
                state = json.load(f)
            keywords = state["KEYWORDS"]
            priority = state.get("PRIORITY_KEYWORDS", _DEFAULT_PRIORITY_KEYWORDS)
            max_pages = state.get("MAX_PAGES", _DEFAULT_MAX_PAGES)
            total = sum(len(v) for v in keywords.values())
            print(f"✅ Loaded keyword state from {KEYWORD_STATE_FILE.name}: "
                  f"{total} keywords across {len(keywords)} categories")
            return keywords, priority, max_pages
        except (KeyError, json.JSONDecodeError) as e:
            print(f"⚠️  {KEYWORD_STATE_FILE.name} malformed ({e}); using defaults")
    return _DEFAULT_KEYWORDS, _DEFAULT_PRIORITY_KEYWORDS, _DEFAULT_MAX_PAGES


KEYWORDS, PRIORITY_KEYWORDS, MAX_PAGES = _load_keyword_state()
ALL_KEYWORDS = [kw for group in KEYWORDS.values() for kw in group]

AMAZON_SHOES_CATEGORY = "672123011"


# ─────────────────────────────────────────────────────────────────────
# SECTION 3 — GOOGLE TRENDS
# ─────────────────────────────────────────────────────────────────────

def collect_google_trends():
    """
    Collect weekly Google Trends interest for all keywords.

    Returns:
        (all_trends, df_summary)
        all_trends : dict[group_name -> DataFrame of weekly interest]
        df_summary : DataFrame ranking all keywords by avg interest
    """
    pytrends = TrendReq(hl="en-US", tz=360)
    all_trends = {}
    BATCH_SIZE = 5  # pytrends hard limit

    for group_name, keyword_list in KEYWORDS.items():
        print(f"\n🔍 Fetching trends for '{group_name}' ({len(keyword_list)} keywords)")
        batches = [keyword_list[i:i + BATCH_SIZE] for i in range(0, len(keyword_list), BATCH_SIZE)]
        group_frames = []

        for b_idx, batch in enumerate(batches):
            print(f"   Batch {b_idx + 1}/{len(batches)}: {batch}")
            for attempt in range(1, 4):
                try:
                    pytrends.build_payload(batch, timeframe="today 12-m", geo="US")
                    df_batch = pytrends.interest_over_time()
                    if "isPartial" in df_batch.columns:
                        df_batch = df_batch.drop(columns=["isPartial"])
                    group_frames.append(df_batch[batch])

                    avg = df_batch[batch].mean().sort_values(ascending=False).round(1)
                    for kw, score in avg.items():
                        print(f"      {kw:<45} → {score}")
                    time.sleep(10)
                    break
                except Exception as e:
                    if "429" in str(e):
                        wait = 60 * attempt
                        print(f"   ⚠️  Rate limited (attempt {attempt}/3). Waiting {wait}s...")
                        time.sleep(wait)
                    else:
                        print(f"   ❌ Error: {str(e)[:80]}")
                        break

        if group_frames:
            df_group = pd.concat(group_frames, axis=1)
            df_group["keyword_group"] = group_name
            all_trends[group_name] = df_group
            print(f"   ✅ Group complete — {len(df_group)} weekly data points")
        time.sleep(15)  # longer pause between categories

    # Summary table
    summary_rows = []
    for group_name, df_trend in all_trends.items():
        kw_cols = [c for c in df_trend.columns if c != "keyword_group"]
        for kw in kw_cols:
            series = df_trend[kw]
            summary_rows.append({
                "keyword": kw,
                "group": group_name,
                "avg_interest": round(series.mean(), 1),
                "peak_interest": int(series.max()),
                "min_interest": int(series.min()),
                "peak_month": series.idxmax().strftime("%B %Y") if not series.empty else "N/A",
            })
    df_summary = pd.DataFrame(summary_rows).sort_values("avg_interest", ascending=False).reset_index(drop=True)

    # Save
    for group_name, df_trend in all_trends.items():
        df_trend.to_csv(OUTPUT_DIR / f"trends_{group_name}_{TIMESTAMP}.csv")
    df_summary.to_csv(OUTPUT_DIR / f"trends_summary_{TIMESTAMP}.csv", index=False)
    print(f"\n💾 Trends saved to {OUTPUT_DIR}")

    return all_trends, df_summary


# ─────────────────────────────────────────────────────────────────────
# SECTION 4 — AMAZON SEARCH RESULTS (Rainforest API)
# ─────────────────────────────────────────────────────────────────────

def _parse_product(product: dict, keyword: str, group: str, page: int) -> dict:
    """Flatten one Rainforest product record into the 28-field schema."""
    price_data = product.get("price") or {}
    price = price_data.get("value") if isinstance(price_data, dict) else None
    currency = price_data.get("currency", "USD") if isinstance(price_data, dict) else None

    was_price_data = product.get("was_price") or {}
    was_price = was_price_data.get("value") if isinstance(was_price_data, dict) else None
    discount_pct = round((1 - price / was_price) * 100, 1) if price and was_price and was_price > 0 else None

    bsr_data = product.get("bestseller") or {}
    bsr = bsr_data.get("rank") if isinstance(bsr_data, dict) else None
    bsr_category = bsr_data.get("category") if isinstance(bsr_data, dict) else None

    monthly_sales = (
        product.get("bought_in_past_month")
        or product.get("last_month_sales")
        or product.get("purchases_in_past_month")
    )

    variants = product.get("variants", [])
    variant_count = len(variants) if isinstance(variants, list) else 0

    features = product.get("feature_bullets", [])
    features_text = " | ".join(features) if isinstance(features, list) else (str(features) if features else None)

    coupon = product.get("coupon") or {}
    coupon_text = coupon.get("badge_text") if isinstance(coupon, dict) else None

    delivery = product.get("delivery") or {}
    delivery_text = delivery.get("tagline") if isinstance(delivery, dict) else (str(delivery) if delivery else None)

    title = product.get("title", "") or ""

    return {
        "keyword_searched": keyword,
        "keyword_group": group,
        "search_page": page,
        "search_position": product.get("position"),
        "collection_date": datetime.now().strftime("%Y-%m-%d"),
        "asin": product.get("asin"),
        "title": title,
        "brand": product.get("brand"),
        "url": product.get("link"),
        "price": price,
        "currency": currency,
        "was_price": was_price,
        "discount_pct": discount_pct,
        "rating": product.get("rating"),
        "review_count": product.get("ratings_total"),
        "bestseller_rank": bsr,
        "bsr_category": bsr_category,
        "monthly_sales": monthly_sales,
        "is_prime": product.get("is_prime"),
        "is_sponsored": product.get("is_sponsored"),
        "is_amazon_choice": product.get("amazons_choice", False),
        "is_best_seller": product.get("is_best_seller", False),
        "image_count": len(product.get("images", [])),
        "title_word_count": len(title.split()),
        "variant_count": variant_count,
        "has_coupon": coupon_text is not None,
        "coupon_text": coupon_text,
        "seller_name": product.get("sold_by"),
        "fulfillment": product.get("fulfillment"),
        "delivery_text": delivery_text,
        "climate_pledge": product.get("climate_pledge_friendly", False),
        "feature_bullets": features_text,
    }


def collect_amazon_data():
    """
    Call Rainforest API for every keyword and flatten results.

    Priority keywords get 3 pages, standard keywords get MAX_PAGES.
    Saves raw CSV to data/raw/amazon_search_results_raw_<TIMESTAMP>.csv
    and returns the resulting DataFrame.
    """
    if not RAINFOREST_API_KEY:
        raise RuntimeError(
            "RAINFOREST_API_KEY not set. Copy .env.example to .env and fill it in."
        )

    all_products = []
    failed_requests = []

    priority_calls = len(PRIORITY_KEYWORDS) * 3
    standard_calls = (len(ALL_KEYWORDS) - len(PRIORITY_KEYWORDS)) * MAX_PAGES
    total_calls = priority_calls + standard_calls
    call_count = 0

    print(f"🚀 Starting Amazon data collection ({total_calls} calls)")

    for group_name, keyword_list in KEYWORDS.items():
        print(f"\n📂 Group: {group_name.upper()}")
        for keyword in keyword_list:
            pages = 3 if keyword in PRIORITY_KEYWORDS else MAX_PAGES
            for page in range(1, pages + 1):
                call_count += 1
                print(f"   [{call_count}/{total_calls}] '{keyword}' p{page}...", end=" ")
                try:
                    response = requests.get(
                        "https://api.rainforestapi.com/request",
                        params={
                            "api_key": RAINFOREST_API_KEY,
                            "type": "search",
                            "amazon_domain": "amazon.com",
                            "search_term": keyword,
                            "category_id": AMAZON_SHOES_CATEGORY,
                            "page": page,
                            "sort_by": "featured",
                        },
                        timeout=30,
                    )
                    if response.status_code == 200:
                        products = response.json().get("search_results", [])
                        for p in products:
                            all_products.append(_parse_product(p, keyword, group_name, page))
                        print(f"✅ {len(products)}")
                    else:
                        print(f"❌ HTTP {response.status_code}")
                        failed_requests.append({"keyword": keyword, "page": page, "error": f"HTTP {response.status_code}"})
                except Exception as e:
                    print(f"❌ {str(e)[:50]}")
                    failed_requests.append({"keyword": keyword, "page": page, "error": str(e)})
                time.sleep(2)

    df_amazon = pd.DataFrame(all_products)
    out_path = OUTPUT_DIR / f"amazon_search_results_raw_{TIMESTAMP}.csv"
    df_amazon.to_csv(out_path, index=False)
    print(f"\n💾 Saved {len(df_amazon):,} products → {out_path.name}")

    if failed_requests:
        pd.DataFrame(failed_requests).to_csv(
            OUTPUT_DIR / f"failed_requests_{TIMESTAMP}.csv", index=False
        )
        print(f"⚠️  {len(failed_requests)} failed requests logged")

    return df_amazon


# ─────────────────────────────────────────────────────────────────────
# SECTION 4b — BSR ENRICHMENT VIA DIRECT AMAZON SCRAPING
# ─────────────────────────────────────────────────────────────────────

_USER_AGENTS = [
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/119.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:109.0) "
    "Gecko/20100101 Firefox/121.0",
    "Mozilla/5.0 (X11; Linux x86_64) "
    "AppleWebKit/537.36 (KHTML, like Gecko) Chrome/118.0.0.0 Safari/537.36",
]


def _parse_inline_reviews(soup: BeautifulSoup, asin: str, max_reviews: int = 8) -> list:
    """
    Extract up to `max_reviews` inline reviews from an Amazon product detail
    page soup. Returns list of dicts with asin, review_title, review_text,
    star_rating, verified_purchase, review_date.
    """
    reviews = []
    blocks = soup.select('[data-hook="review"]')[:max_reviews]

    for block in blocks:
        # Title — strip leading "X.X out of 5 stars" prefix that Amazon includes
        title_el = block.select_one('[data-hook="review-title"]')
        review_title = None
        if title_el:
            full = title_el.get_text(" ", strip=True)
            review_title = re.sub(r"^[\d.]+\s*out of 5 stars\s*", "", full).strip() or None

        # Body
        body_el = block.select_one('[data-hook="review-collapsed"]') or block.select_one('[data-hook="review-body"]')
        review_text = None
        if body_el:
            review_text = body_el.get_text(" ", strip=True)
            review_text = re.sub(r"\s*Read more\s*$", "", review_text).strip() or None

        # Star rating
        star_el = block.select_one('[data-hook="review-star-rating"] span') \
            or block.select_one('[data-hook="cmps-review-star-rating"] span')
        star_rating = None
        if star_el:
            m = re.match(r"([\d.]+)", star_el.get_text(strip=True))
            if m:
                star_rating = float(m.group(1))

        # Verified purchase
        verified_purchase = block.select_one('[data-hook="avp-badge"]') is not None

        # Date — "Reviewed in the United States on April 2, 2026"
        date_el = block.select_one('[data-hook="review-date"]')
        review_date = None
        if date_el:
            txt = date_el.get_text(strip=True)
            m = re.search(r"on\s+(.+)$", txt)
            review_date = (m.group(1) if m else txt).strip() or None

        reviews.append({
            "asin": asin,
            "review_title": review_title,
            "review_text": review_text,
            "star_rating": star_rating,
            "verified_purchase": verified_purchase,
            "review_date": review_date,
        })

    return reviews


def scrape_amazon_product(asin: str, max_reviews: int = 8) -> dict:
    """
    Scrape BSR, "bought in past month", and up to `max_reviews` inline
    customer reviews from a single Amazon product detail page.

    Returns a dict with asin, bsr, bsr_category, monthly_sales,
    scrape_status, reviews (list).
    """
    url = f"https://www.amazon.com/dp/{asin}"
    headers = {
        "User-Agent": random.choice(_USER_AGENTS),
        "Accept-Language": "en-US,en;q=0.9",
        "Accept-Encoding": "gzip, deflate, br",
        "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "Connection": "keep-alive",
        "DNT": "1",
    }
    result = {
        "asin": asin,
        "bsr": None,
        "bsr_category": None,
        "monthly_sales": None,
        "is_prime": None,
        "was_price": None,
        "discount_pct": None,
        "image_count": None,
        "variant_count": None,
        "climate_pledge": None,
        "scrape_status": None,
        "reviews": [],
    }

    try:
        response = requests.get(url, headers=headers, timeout=15)
        result["scrape_status"] = response.status_code

        if response.status_code == 200:
            # Strong CAPTCHA detection before parsing. Real product pages
            # are 1-3 MB; Amazon's stealth CAPTCHA is ~5 KB. Any response
            # under 50 KB is not a real product page.
            raw_lower = response.text.lower()
            if (len(response.text) < 50_000
                    or "api-services-support@amazon" in raw_lower
                    or "captcha" in raw_lower
                    or "enter the characters you see" in raw_lower):
                result["scrape_status"] = "captcha"
                return result

            soup = BeautifulSoup(response.text, "html.parser")
            page_text = soup.get_text(separator=" ")

            bsr_match = re.search(
                r"#([\d,]+)\s+in\s+([\w\s,&]+?)(?:\s*\(|#|\n|$)", page_text
            )
            if not bsr_match:
                bsr_match = re.search(
                    r"#([\d,]+)\s+in\s+([\w\s,&]+?)(?:\s*\(|<|#)", response.text
                )
            if bsr_match:
                result["bsr"] = int(bsr_match.group(1).replace(",", ""))
                result["bsr_category"] = bsr_match.group(2).strip()

            sales_match = re.search(
                r"([\d,]+\+?)\s*bought in past month", page_text, re.IGNORECASE
            )
            if sales_match:
                result["monthly_sales"] = sales_match.group(1).replace(",", "")

            # ── Prime badge ──────────────────────────────────────
            result["is_prime"] = soup.select_one("i.a-icon-prime") is not None \
                or "a-icon-prime" in response.text

            # ── Was-price (strike-through) and discount ──────────
            was_el = (
                soup.select_one("span.basisPrice .a-offscreen")
                or soup.select_one("span.priceBlockStrikePriceString")
                or soup.select_one('span[data-a-strike="true"] .a-offscreen')
            )
            if was_el:
                m = re.search(r"[\d,.]+", was_el.get_text(strip=True))
                if m:
                    result["was_price"] = float(m.group().replace(",", ""))
            cur_el = soup.select_one("span.priceToPay .a-offscreen") \
                or soup.select_one("span#priceblock_ourprice")
            cur_price = None
            if cur_el:
                m = re.search(r"[\d,.]+", cur_el.get_text(strip=True))
                if m:
                    cur_price = float(m.group().replace(",", ""))
            if result["was_price"] and cur_price and result["was_price"] > 0:
                result["discount_pct"] = round(
                    (1 - cur_price / result["was_price"]) * 100, 1
                )

            # ── Image count (gallery thumbnails) ─────────────────
            alt_images = soup.select_one("#altImages")
            if alt_images:
                thumbs = alt_images.select("li.imageThumbnail img")
                if not thumbs:
                    thumbs = alt_images.select("img")
                result["image_count"] = len(thumbs)
            else:
                result["image_count"] = len(soup.select("#imageBlock img"))

            # ── Variant count (color/size swatches) ──────────────
            twister = soup.select_one("#twister")
            if twister:
                swatches = twister.select("li[data-defaultasin]") \
                    or twister.select("option:not([value=''])")
                result["variant_count"] = len(swatches)
            else:
                result["variant_count"] = 0

            # ── Climate Pledge Friendly badge ────────────────────
            result["climate_pledge"] = (
                "climate pledge friendly" in page_text.lower()
                or soup.select_one("#climatePledgeFriendly") is not None
            )

            # Inline reviews from the product detail page
            result["reviews"] = _parse_inline_reviews(soup, asin, max_reviews=max_reviews)

        elif response.status_code in (503, 429, 403):
            result["scrape_status"] = "blocked"
        elif response.status_code == 404:
            result["scrape_status"] = "not_found"

    except requests.exceptions.Timeout:
        result["scrape_status"] = "timeout"
    except Exception as e:
        result["scrape_status"] = f"error: {str(e)[:50]}"

    return result


def enrich_with_scraping(df_amazon: pd.DataFrame, top_n_per_cat: int = 175) -> pd.DataFrame:
    """
    Enrich df_amazon with BSR + monthly sales scraped directly from Amazon.

    Selects top N ASINs per category by review count, scrapes each product
    page with user-agent rotation + random delay, checkpoints every 50 ASINs,
    and auto-pauses 60s if the block rate exceeds 30%.

    Saves data/raw/amazon_enriched_<TIMESTAMP>.csv and returns the merged df.
    """
    df_deduped = (
        df_amazon
        .sort_values("review_count", ascending=False)
        .drop_duplicates(subset="asin", keep="first")
    )
    priority = (
        df_deduped
        .groupby("keyword_group", group_keys=False)
        .apply(lambda x: x.nlargest(top_n_per_cat, "review_count"), include_groups=False)
        .reset_index()
    )
    asin_list = priority["asin"].dropna().unique().tolist()

    est_minutes = round(len(asin_list) * 3.5 / 60)
    print(f"📊 Scraping {len(asin_list):,} ASINs  (~{est_minutes} min estimated)")
    print("=" * 60)

    scraped_results = []
    all_inline_reviews = []
    blocked_count = 0
    success_count = 0
    bsr_count = 0
    sales_count = 0
    review_count = 0

    for i, asin in enumerate(asin_list):
        result = scrape_amazon_product(asin)
        reviews = result.pop("reviews", [])
        scraped_results.append(result)
        all_inline_reviews.extend(reviews)

        if result["scrape_status"] == 200:
            success_count += 1
            if result["bsr"]:
                bsr_count += 1
            if result["monthly_sales"]:
                sales_count += 1
            review_count += len(reviews)
            bsr_str = f"BSR:{result['bsr']}" if result["bsr"] else "BSR:—"
            sales_str = f" Sales:{result['monthly_sales']}" if result["monthly_sales"] else ""
            rev_str = f" Rev:{len(reviews)}" if reviews else ""
            print(f"   [{i + 1:>4}/{len(asin_list)}] ✅ {asin}  {bsr_str}{sales_str}{rev_str}")
        else:
            blocked_count += 1
            print(f"   [{i + 1:>4}/{len(asin_list)}] ❌ {asin}  {result['scrape_status']}")

        # Checkpoint every 50 ASINs
        if (i + 1) % 50 == 0:
            pd.DataFrame(scraped_results).to_csv(
                OUTPUT_DIR / f"bsr_checkpoint_{i + 1}asins_{TIMESTAMP}.csv", index=False
            )
            if all_inline_reviews:
                pd.DataFrame(all_inline_reviews).to_csv(
                    OUTPUT_DIR / f"reviews_checkpoint_{i + 1}asins_{TIMESTAMP}.csv", index=False
                )
            block_rate = blocked_count / (i + 1) * 100
            print(
                f"\n   💾 Checkpoint {i + 1}/{len(asin_list)}  "
                f"success:{success_count / (i + 1) * 100:.0f}%  "
                f"BSR:{bsr_count / (i + 1) * 100:.0f}%  "
                f"reviews:{review_count}  "
                f"block:{block_rate:.0f}%\n"
            )
            if block_rate > 30:
                print(f"   ⚠️  High block rate — pausing 60s...")
                time.sleep(60)
                blocked_count = 0

        time.sleep(random.uniform(2, 5))

    df_scraped = pd.DataFrame(scraped_results)

    # Save the inline reviews as a separate CSV for Component 2
    df_reviews = pd.DataFrame(all_inline_reviews)
    if len(df_reviews):
        reviews_path = OUTPUT_DIR / f"amazon_inline_reviews_raw_{TIMESTAMP}.csv"
        df_reviews.to_csv(reviews_path, index=False)
        print(f"💾 Saved {len(df_reviews):,} inline reviews from "
              f"{df_reviews['asin'].nunique()} ASINs → {reviews_path.name}")
    print(f"\n{'=' * 60}")
    print(f"✅ Scraping complete!")
    print(f"   Attempted        : {len(asin_list):,}")
    print(f"   Successful (200) : {success_count:,} ({success_count / len(asin_list) * 100:.1f}%)")
    print(f"   BSR collected    : {bsr_count:,} ({bsr_count / len(asin_list) * 100:.1f}%)")
    print(f"   Monthly sales    : {sales_count:,} ({sales_count / len(asin_list) * 100:.1f}%)")
    print(f"   Inline reviews   : {review_count:,} total")

    df_enriched = df_amazon.merge(
        df_scraped[["asin", "bsr", "bsr_category", "monthly_sales", "scrape_status"]],
        on="asin",
        how="left",
        suffixes=("_original", "_scraped"),
    )
    df_enriched["bestseller_rank"] = df_enriched["bsr"].fillna(df_enriched["bestseller_rank"])
    if "bsr_category_scraped" in df_enriched.columns:
        df_enriched["bsr_category"] = (
            df_enriched["bsr_category_scraped"].fillna(df_enriched["bsr_category_original"])
        )
    if "monthly_sales_scraped" in df_enriched.columns:
        df_enriched["monthly_sales"] = (
            df_enriched["monthly_sales_scraped"].fillna(df_enriched["monthly_sales_original"])
        )

    drop_cols = [c for c in df_enriched.columns if c.endswith("_original") or c.endswith("_scraped") or c == "bsr"]
    df_enriched = df_enriched.drop(columns=drop_cols, errors="ignore")

    out_path = OUTPUT_DIR / f"amazon_enriched_{TIMESTAMP}.csv"
    df_enriched.to_csv(out_path, index=False)
    print(f"💾 Saved enriched dataset → {out_path.name}")

    return df_enriched


# ─────────────────────────────────────────────────────────────────────
# SECTION 4c — BSR RECOVERY (scrape only ASINs missing BSR)
# ─────────────────────────────────────────────────────────────────────

def collect_missing_bsr(
    df_amazon: pd.DataFrame,
    enriched_path: Path,
    top_n_per_cat: int = 175,
    max_consecutive_captcha: int = 5,
    base_delay_range: tuple = (4, 8),
    pause_every: int = 30,
    pause_duration: int = 30,
) -> pd.DataFrame:
    """
    Recover BSR + reviews for ASINs that were captcha'd in a previous run.

    Reads the existing enriched CSV, identifies priority-list ASINs that
    still don't have BSR, and scrapes only those with safer delays and
    hard-bail on consecutive CAPTCHAs.

    Writes:
      - bsr_recovery_{TIMESTAMP}.csv (just the recovered rows)
      - amazon_enriched_v2_{TIMESTAMP}.csv (merged into the original)
      - reviews_recovery_{TIMESTAMP}.csv (inline reviews collected in same pass)
    """
    df_enriched = pd.read_csv(enriched_path)
    have_bsr = set(df_enriched.loc[df_enriched["bestseller_rank"].notna(), "asin"].unique())

    # Rebuild the priority list: top N per category by review count
    df_deduped = (
        df_amazon
        .sort_values("review_count", ascending=False)
        .drop_duplicates(subset="asin", keep="first")
    )
    priority = pd.concat([
        df_deduped[df_deduped["keyword_group"] == cat].nlargest(top_n_per_cat, "review_count")
        for cat in df_deduped["keyword_group"].unique()
    ], ignore_index=True)

    # Interleave missing ASINs across categories so if CAPTCHA hits mid-run
    # we still get *some* coverage per category rather than finishing one
    # category entirely before moving to the next.
    missing_by_cat = {}
    for cat in priority["keyword_group"].unique():
        cat_asins = priority.loc[priority["keyword_group"] == cat, "asin"].dropna().tolist()
        missing_by_cat[cat] = [a for a in cat_asins if a not in have_bsr]

    asin_list = []
    while any(missing_by_cat.values()):
        for cat in list(missing_by_cat.keys()):
            if missing_by_cat[cat]:
                asin_list.append(missing_by_cat[cat].pop(0))

    print(f"📊 Recovery target: {len(asin_list):,} ASINs missing BSR")
    print(f"   Already have BSR   : {len(have_bsr):,}")
    print(f"   Base delay         : {base_delay_range[0]}-{base_delay_range[1]}s")
    print(f"   Long pause         : {pause_duration}s every {pause_every} ASINs")
    print(f"   Auto-bail on       : {max_consecutive_captcha} consecutive CAPTCHAs")
    print("=" * 60)

    scraped_results = []
    all_inline_reviews = []
    consecutive_captcha = 0
    success_count = 0
    bsr_count = 0
    review_count = 0
    captcha_total = 0

    for i, asin in enumerate(asin_list):
        result = scrape_amazon_product(asin)
        reviews = result.pop("reviews", [])
        scraped_results.append(result)
        all_inline_reviews.extend(reviews)

        status = result["scrape_status"]
        if status == "captcha":
            consecutive_captcha += 1
            captcha_total += 1
            print(f"   [{i + 1:>4}/{len(asin_list)}] ⚠️  {asin}  CAPTCHA ({consecutive_captcha}/{max_consecutive_captcha})")
            if consecutive_captcha >= max_consecutive_captcha:
                print(f"\n🛑 {max_consecutive_captcha} consecutive CAPTCHAs — aborting recovery.")
                break
        elif status == 200:
            consecutive_captcha = 0
            success_count += 1
            if result["bsr"]:
                bsr_count += 1
            review_count += len(reviews)
            bsr_str = f"BSR:{result['bsr']}" if result["bsr"] else "BSR:—"
            rev_str = f" Rev:{len(reviews)}" if reviews else ""
            print(f"   [{i + 1:>4}/{len(asin_list)}] ✅ {asin}  {bsr_str}{rev_str}")
        else:
            consecutive_captcha = 0
            print(f"   [{i + 1:>4}/{len(asin_list)}] ❌ {asin}  {status}")

        # Checkpoint every 25 ASINs
        if (i + 1) % 25 == 0:
            pd.DataFrame(scraped_results).to_csv(
                OUTPUT_DIR / f"bsr_recovery_checkpoint_{i + 1}asins_{TIMESTAMP}.csv", index=False
            )
            if all_inline_reviews:
                pd.DataFrame(all_inline_reviews).to_csv(
                    OUTPUT_DIR / f"reviews_recovery_checkpoint_{i + 1}asins_{TIMESTAMP}.csv", index=False
                )
            done = i + 1
            print(
                f"\n   💾 Checkpoint {done}/{len(asin_list)}  "
                f"success:{success_count / done * 100:.0f}%  "
                f"BSR:{bsr_count / done * 100:.0f}%  "
                f"reviews:{review_count}  "
                f"captchas:{captcha_total}\n"
            )

        # Long pause every `pause_every` ASINs to cool off
        if (i + 1) % pause_every == 0 and (i + 1) < len(asin_list):
            print(f"   ⏸  Cooling off {pause_duration}s...")
            time.sleep(pause_duration)
        else:
            time.sleep(random.uniform(*base_delay_range))

    # Save recovery results
    df_recovered = pd.DataFrame(scraped_results)
    recovery_path = OUTPUT_DIR / f"bsr_recovery_{TIMESTAMP}.csv"
    df_recovered.to_csv(recovery_path, index=False)
    print(f"\n💾 Saved {len(df_recovered):,} recovery rows → {recovery_path.name}")

    if all_inline_reviews:
        df_reviews = pd.DataFrame(all_inline_reviews)
        reviews_path = OUTPUT_DIR / f"amazon_inline_reviews_raw_{TIMESTAMP}.csv"
        df_reviews.to_csv(reviews_path, index=False)
        print(f"💾 Saved {len(df_reviews):,} inline reviews → {reviews_path.name}")

    # Merge recovered BSR back into a new enriched CSV
    recovered_with_bsr = df_recovered[df_recovered["bsr"].notna()][
        ["asin", "bsr", "bsr_category", "monthly_sales"]
    ].rename(columns={
        "bsr": "bsr_recovered",
        "bsr_category": "bsr_category_recovered",
        "monthly_sales": "monthly_sales_recovered",
    })
    df_merged = df_enriched.merge(recovered_with_bsr, on="asin", how="left")
    df_merged["bestseller_rank"] = df_merged["bsr_recovered"].fillna(df_merged["bestseller_rank"])
    df_merged["bsr_category"] = df_merged["bsr_category_recovered"].fillna(df_merged["bsr_category"])
    df_merged["monthly_sales"] = df_merged["monthly_sales_recovered"].fillna(df_merged["monthly_sales"])
    df_merged = df_merged.drop(columns=[c for c in df_merged.columns if c.endswith("_recovered")])

    v2_path = OUTPUT_DIR / f"amazon_enriched_v2_{TIMESTAMP}.csv"
    df_merged.to_csv(v2_path, index=False)
    new_bsr = df_merged["bestseller_rank"].notna().sum()
    print(f"\n💾 Saved merged → {v2_path.name}")
    print(f"   BSR rows: {df_enriched['bestseller_rank'].notna().sum():,} → {new_bsr:,}")

    return df_merged


# ─────────────────────────────────────────────────────────────────────
# SECTION 5 — INLINE REVIEW SCRAPING (for Component 2 sentiment model)
# ─────────────────────────────────────────────────────────────────────
#
# Amazon's /product-reviews/ URL is gated behind a sign-in wall for
# unauthenticated clients, so we instead read the inline reviews that
# appear on the regular product detail page. scrape_amazon_product()
# already parses these. This function is a reviews-only pass for the
# case where BSR enrichment has already run (and thus saved
# amazon_enriched_*.csv) but the reviews CSV is not yet on disk —
# e.g. if you ran enrichment before inline review extraction existed.
# ─────────────────────────────────────────────────────────────────────

def collect_inline_reviews_only(df_amazon: pd.DataFrame, top_n_per_cat: int = 175, max_reviews: int = 8) -> pd.DataFrame:
    """
    Scrape inline reviews for the top ASINs per category using the same
    scrape_amazon_product() helper, but discards the BSR fields since we
    already have them. Saves amazon_inline_reviews_raw_<TIMESTAMP>.csv.
    """
    df_deduped = (
        df_amazon
        .sort_values("review_count", ascending=False)
        .drop_duplicates(subset="asin", keep="first")
    )
    priority = (
        df_deduped
        .groupby("keyword_group", group_keys=False)
        .apply(lambda x: x.nlargest(top_n_per_cat, "review_count"), include_groups=False)
        .reset_index()
    )
    asin_list = priority["asin"].dropna().unique().tolist()

    est_minutes = round(len(asin_list) * 3.5 / 60)
    print(f"📝 Scraping inline reviews for {len(asin_list):,} ASINs  (~{est_minutes} min estimated)")
    print("=" * 60)

    all_reviews = []
    for i, asin in enumerate(asin_list):
        result = scrape_amazon_product(asin, max_reviews=max_reviews)
        reviews = result.get("reviews", [])
        all_reviews.extend(reviews)
        print(f"   [{i + 1:>4}/{len(asin_list)}] {asin}  {len(reviews)} reviews")

        if (i + 1) % 10 == 0:
            pd.DataFrame(all_reviews).to_csv(
                OUTPUT_DIR / f"reviews_checkpoint_{i + 1}asins_{TIMESTAMP}.csv", index=False
            )
            print(f"   💾 Checkpoint: {len(all_reviews)} reviews from {i + 1} ASINs")

        time.sleep(random.uniform(2, 5))

    df_reviews = pd.DataFrame(all_reviews)
    out_path = OUTPUT_DIR / f"amazon_inline_reviews_raw_{TIMESTAMP}.csv"
    df_reviews.to_csv(out_path, index=False)

    asins_with_reviews = df_reviews["asin"].nunique() if len(df_reviews) else 0
    print(f"\n{'=' * 60}")
    print(f"✅ Inline review scraping complete!")
    print(f"   ASINs attempted     : {len(asin_list):,}")
    print(f"   ASINs with reviews  : {asins_with_reviews:,}")
    print(f"   Total reviews       : {len(df_reviews):,}")
    print(f"💾 Saved → {out_path.name}")

    return df_reviews


# ─────────────────────────────────────────────────────────────────────
# SECTION 6 — SUMMARY
# ─────────────────────────────────────────────────────────────────────

def print_summary(df_enriched: pd.DataFrame):
    print("\n" + "=" * 65)
    print("   AAI-590 CAPSTONE — DATA COLLECTION COMPLETE")
    print("=" * 65)
    print(f"   Date : {datetime.now().strftime('%B %d, %Y %H:%M')}")
    print(f"   Saved to : {OUTPUT_DIR}")
    print("-" * 65)

    saved_files = sorted(os.listdir(OUTPUT_DIR))
    for filename in saved_files:
        size_mb = (OUTPUT_DIR / filename).stat().st_size / (1024 * 1024)
        print(f"   📄 {filename:<52} {size_mb:.2f} MB")

    print("-" * 65)
    bsr_count = df_enriched["bestseller_rank"].notna().sum() if "bestseller_rank" in df_enriched.columns else 0
    sales_count = df_enriched["monthly_sales"].notna().sum() if "monthly_sales" in df_enriched.columns else 0
    total = len(df_enriched)
    print(f"   Total rows                 : {total:>8,}")
    print(f"   Rows with BSR              : {bsr_count:>8,} ({bsr_count / max(total, 1) * 100:.1f}%)")
    print(f"   Rows with monthly sales    : {sales_count:>8,} ({sales_count / max(total, 1) * 100:.1f}%)")
    print(f"   Keywords                   : {len(ALL_KEYWORDS):>8}")
    print(f"   Categories                 : {list(KEYWORDS.keys())}")
    print("=" * 65)


# ─────────────────────────────────────────────────────────────────────
# SKIP-DETECTION HELPERS
# ─────────────────────────────────────────────────────────────────────

def _find_one(pattern: str):
    """Return the most recent file matching pattern in OUTPUT_DIR, or None."""
    matches = sorted(glob.glob(str(OUTPUT_DIR / pattern)))
    return matches[-1] if matches else None


def _load_existing_trends():
    """Load trends_*.csv files back into an all_trends dict + summary df."""
    all_trends = {}
    for group in KEYWORDS.keys():
        path = _find_one(f"trends_{group}_*.csv")
        if path:
            all_trends[group] = pd.read_csv(path, index_col=0, parse_dates=True)
    summary_path = _find_one("trends_summary_*.csv")
    df_summary = pd.read_csv(summary_path) if summary_path else pd.DataFrame()
    return all_trends, df_summary


# ─────────────────────────────────────────────────────────────────────
# MAIN
# ─────────────────────────────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 60)
    print("  FOOTWEAR MARKET INTELLIGENCE — DATA COLLECTION")
    print(f"  {datetime.now().strftime('%B %d, %Y %H:%M')}")
    print("=" * 60)

    trends_files = glob.glob(str(OUTPUT_DIR / "trends_*.csv"))
    trends_group_files = [f for f in trends_files if "summary" not in f and "related" not in f]
    raw_amazon_file = _find_one("amazon_search_results_raw_*.csv")
    enriched_file = _find_one("amazon_enriched_*.csv")
    reviews_file = _find_one("amazon_inline_reviews_raw_*.csv")

    print(f"\n📂 Files found in {OUTPUT_DIR}:")
    print(f"   Trends group files : {len(trends_group_files)} / {len(KEYWORDS)}")
    print(f"   Raw Amazon data    : {'✅ ' + Path(raw_amazon_file).name if raw_amazon_file else '❌ Not found'}")
    print(f"   Enriched data      : {'✅ ' + Path(enriched_file).name if enriched_file else '❌ Not found'}")
    print(f"   Inline reviews     : {'✅ ' + Path(reviews_file).name if reviews_file else '❌ Not found'}")

    # ── Section 3: Google Trends ─────────────────────────────────────
    if len(trends_group_files) >= len(KEYWORDS):
        print(f"\n✅ Trends data already present — skipping Section 3")
        all_trends, df_summary = _load_existing_trends()
    else:
        print(f"\n🔍 Running Section 3: Google Trends...")
        all_trends, df_summary = collect_google_trends()

    # ── Section 4: Amazon Rainforest ─────────────────────────────────
    if raw_amazon_file:
        print(f"\n✅ Amazon raw data already present — skipping Section 4")
        df_amazon = pd.read_csv(raw_amazon_file)
        print(f"   Loaded: {len(df_amazon):,} products")
    else:
        print(f"\n🔍 Running Section 4: Amazon data collection...")
        df_amazon = collect_amazon_data()

    # ── Section 4b: BSR enrichment + inline reviews in one pass ──────
    # When enrichment runs, inline reviews are collected for free alongside
    # BSR because both come from the same product detail page fetch.
    if enriched_file:
        print(f"\n✅ Enriched data already present — loading it")
        df_enriched = pd.read_csv(enriched_file)
        print(f"   Loaded: {len(df_enriched):,} rows")
    else:
        print(f"\n🔍 Running Section 4b: BSR + inline reviews scraping...")
        df_enriched = enrich_with_scraping(df_amazon)

    # ── Section 5: Inline reviews (fallback if enrichment ran without them)
    if reviews_file:
        print(f"\n✅ Inline reviews already present — skipping Section 5")
    else:
        print(f"\n🔍 Running Section 5: Inline review scraping (reviews-only pass)...")
        collect_inline_reviews_only(df_amazon)

    print_summary(df_enriched)
