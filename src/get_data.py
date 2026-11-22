import requests
from pathlib import Path

url = "https://stooq.com/db/d/?d=20261122&t=d"
headers = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36",
    "Referer": "https://stooq.com/db/h/",
    "Cookie": "PASTE_YOUR_SESSION_COOKIE_HERE"
}

response = requests.get(url, headers=headers, stream=True)
if "zip" in response.headers.get("Content-Type", "") or response.content[:4] == b"PK\x03\x04":
    Path("d_world_txt.zip").write_bytes(response.content)
    print("Saved d_world_txt.zip")
else:
    print("Still blocked—session cookie may have expired or daily IP quota was reached.")


from bs4 import BeautifulSoup

soup = BeautifulSoup(response.text, "html.parser")
print(soup.get_text(" ", strip=True)[:500])
