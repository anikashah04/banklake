"""Open the BankLake app in a real browser so Streamlit Community Cloud counts it as a visit.
If the app is already asleep, click the wake-up button and wait for it to load."""
import os
from playwright.sync_api import sync_playwright

URL = os.environ.get("APP_URL", "https://banklake.streamlit.app")

with sync_playwright() as p:
    browser = p.chromium.launch()
    page = browser.new_page()
    page.goto(URL, wait_until="domcontentloaded", timeout=120_000)
    wake = page.get_by_role("button", name="Yes, get this app back up!")
    try:
        wake.wait_for(timeout=20_000)
        wake.click()
        print("App was asleep: wake-up button clicked")
    except Exception:
        print("App was already awake")
    # keep the page open so the app's websocket session registers as traffic
    page.wait_for_timeout(90_000)
    browser.close()
