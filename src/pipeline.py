import argparse
from prefect import flow
from prefect.futures import wait

from src.get_data import fetch_macro_task, fetch_prices_task, fetch_profiles_task
from src.pipelines.bronze_ingest import ingest_bronze_task
from src.pipelines.silver_dim_ticker import update_dim_ticker
from src.pipelines.silver_transform import build_daily_market


@flow(name="daily-market-lakehouse")
def daily_lakehouse_flow(full_refresh: bool = False) -> None:

    prices_file = fetch_prices_task.submit()
    profiles_file = fetch_profiles_task.submit()
    macro_file = fetch_macro_task.submit()

    b_prices = ingest_bronze_task.submit("stock_prices", prices_file)
    b_profiles = ingest_bronze_task.submit("ticker_profiles", profiles_file)
    b_macro = ingest_bronze_task.submit("macro_rates", macro_file)

    wait([b_prices, b_profiles, b_macro])

    # 4. Run Silver sequentially (dim_ticker must finish before fact join)
    update_dim_ticker()
    build_daily_market(full_refresh=full_refresh)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--full-refresh", action="store_true")
    daily_lakehouse_flow(full_refresh=parser.parse_args().full_refresh)
