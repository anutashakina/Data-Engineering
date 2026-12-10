import csv
from concurrent.futures import ThreadPoolExecutor
from datetime import date, timedelta
import json
from pathlib import Path
import re
from urllib.parse import urlencode
from urllib.error import HTTPError, URLError
from urllib.request import urlopen
from xml.etree import ElementTree

import pyarrow as pa
from pyspark.sql import functions as F

from src.skill_counts import ROLE, ROOT, TITLE_PATTERN

RUBLE = ("RUR", "RUB")
RATE_FILE = Path("cbr_rates.csv")
RATE_COLUMNS = ("publication_date", "currency", "rubles_per_unit")


def fetch_day(day):
    parameter = urlencode({"date_req": day.strftime("%d/%m/%Y")})
    try:
        with urlopen(f"https://www.cbr.ru/scripts/XML_daily.asp?{parameter}", timeout=8) as response:
            quotes = ElementTree.fromstring(response.read())
        return {
            row.findtext("CharCode"): float(row.findtext("Value").replace(",", ".")) / int(row.findtext("Nominal"))
            for row in quotes.findall("Valute")
        }
    except (URLError, TimeoutError, ElementTree.ParseError):
        return fetch_mirror(day)


def fetch_mirror(day):
    # On holidays, the most recent official rate remains in force.
    for offset in range(10):
        valid_day = day - timedelta(days=offset)
        url = f"https://www.cbr-xml-daily.ru/archive/{valid_day:%Y/%m/%d}/daily_json.js"
        try:
            with urlopen(url, timeout=15) as response:
                quotes = json.load(response)["Valute"]
            return {currency: quote["Value"] / quote["Nominal"] for currency, quote in quotes.items()}
        except HTTPError as error:
            if error.code != 404:
                raise
    raise ValueError(f"В архиве курсов нет котировок на {day} и предыдущие 9 дней")


def load_rates(requested, cache):
    rates = {}
    if cache.exists():
        with cache.open(encoding="utf-8", newline="") as stream:
            for row in csv.DictReader(stream):
                key = date.fromisoformat(row["publication_date"]), row["currency"]
                rates[key] = float(row["rubles_per_unit"])

    missing = requested - rates.keys()
    if missing:
        days = sorted({day for day, _ in missing})
        print(f"Банк России: загрузка курсов на {len(days)} дат", flush=True)
        with ThreadPoolExecutor(max_workers=4) as threads:
            quotes = dict(zip(days, threads.map(fetch_day, days), strict=True))
        for day, currency in missing:
            if currency in quotes[day]:
                rates[day, currency] = quotes[day][currency]
        cache.parent.mkdir(parents=True, exist_ok=True)
        with cache.open("w", encoding="utf-8", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(RATE_COLUMNS)
            writer.writerows((day.isoformat(), currency, rate) for (day, currency), rate in sorted(rates.items()))

    return [(day, currency, rates[day, currency]) for day, currency in sorted(requested & rates.keys())]


def attach_fx(variant):
    requested = {
        (row.publication_date, row.currency)
        for row in variant.where(
            F.col("publication_date").isNotNull() & (F.col("currency") != "") & ~F.col("currency").isin(*RUBLE)
        ).select("publication_date", "currency").distinct().collect()
    }
    rows = load_rates(requested, RATE_FILE)
    exchange = variant.sparkSession.createDataFrame(pa.Table.from_arrays(
        [pa.array([row[0] for row in rows], type=pa.date32()),
         pa.array([row[1] for row in rows], type=pa.string()),
         pa.array([row[2] for row in rows], type=pa.float64())],
        names=list(RATE_COLUMNS),
    ))
    with_rates = variant.join(F.broadcast(exchange), ["publication_date", "currency"], "left")
    return with_rates.withColumn(
        "rubles_per_unit", F.when(F.col("currency").isin(*RUBLE), 1.0).otherwise(F.col("rubles_per_unit")),
    )


def to_net(monthly, gross, publication_date):
    annual = monthly * 12
    before_2025 = F.least(annual, F.lit(5_000_000)) * 0.13 + F.greatest(annual - 5_000_000, F.lit(0)) * 0.15
    from_2025 = F.least(annual, F.lit(2_400_000)) * 0.13
    for lower, upper, rate in ((2_400_000, 5_000_000, 0.15), (5_000_000, 20_000_000, 0.18), (20_000_000, 50_000_000, 0.20)):
        from_2025 += F.greatest(F.least(annual, F.lit(upper)) - lower, F.lit(0)) * rate
    from_2025 += F.greatest(annual - 50_000_000, F.lit(0)) * 0.22
    tax = F.when(F.year(publication_date) < 2025, before_2025).otherwise(from_2025)
    return F.when(gross, F.round(monthly - tax / 12, 2)).otherwise(monthly)


if __name__ == "__main__":
    # Preload the exchange-rate cache from a shell with access to the Bank of Russia.
    pattern = re.compile(TITLE_PATTERN, re.IGNORECASE)
    csv.field_size_limit(2**31 - 1)
    with (ROOT / "data/vacancies.csv").open(encoding="utf-8-sig", newline="") as stream:
        required = {
            (date.fromisoformat(row["published_at"][:10]), row["currency"])
            for row in csv.DictReader(stream)
            if row["currency"] and row["currency"] not in RUBLE and row["published_at"]
            and row["role"] == ROLE and pattern.search(row["name"])
        }
    cached = load_rates(required, Path(__file__).parent / ".local" / RATE_FILE)
    print(f"Курсы получены: {len(cached)} из {len(required)} пар дата/валюта")
