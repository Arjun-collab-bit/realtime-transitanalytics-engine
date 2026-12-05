"""Capture report screenshots of the running stack (hi-res PNG, 2x scale).

    python scripts/capture_screenshots.py OUT_DIR
"""
import asyncio
import sys
from pathlib import Path

import httpx
from playwright.async_api import async_playwright

OUT = Path(sys.argv[1] if len(sys.argv) > 1 else "docs/screenshots")
OUT.mkdir(parents=True, exist_ok=True)
API = "http://localhost:8000"


async def main():
    token = httpx.post(f"{API}/api/v1/auth/token",
                       data={"username": "dispatcher", "password": "dispatcher123"}).json()["access_token"]
    async with async_playwright() as p:
        b = await p.chromium.launch()
        ctx = await b.new_context(viewport={"width": 1600, "height": 950}, device_scale_factor=2)
        await ctx.add_init_script(f"localStorage.setItem('transit_token', '{token}')")
        page = await ctx.new_page()

        # --- dashboard: live map
        await page.goto(API, wait_until="networkidle")
        await page.wait_for_timeout(9000)
        await page.screenshot(path=OUT / "dashboard_live.png")

        # --- delay heatmap + congestion
        await page.click("#toggle-congestion")
        await page.wait_for_timeout(4000)
        await page.screenshot(path=OUT / "dashboard_congestion.png")
        await page.click("#toggle-congestion")
        await page.click("#toggle-heatmap")
        await page.wait_for_timeout(3000)
        await page.screenshot(path=OUT / "dashboard_heatmap.png")
        await page.click("#toggle-heatmap")

        # --- drill-down on a delayed bus that has been running a while
        vid = await page.evaluate("""() => {
            const vs = [...state.vehicles.values()].map(r => r.v)
              .filter(v => v.status === 'MINOR_DELAY' && v.dist_along_m > 3000);
            return (vs[0] || [...state.vehicles.values()][0].v).vehicle_id; }""")
        await page.evaluate(f"selectVehicle('{vid}')")
        await page.wait_for_timeout(5000)
        await page.screenshot(path=OUT / "dashboard_drilldown.png")
        await page.click("#drill-close")

        # --- alert feed (right panel, cropped)
        await page.evaluate("document.querySelector('aside').scrollTop = 0")
        await page.wait_for_timeout(500)
        aside = await page.query_selector("aside")
        await aside.screenshot(path=OUT / "dashboard_sidebar.png")

        # --- Swagger / OpenAPI
        await page.goto(f"{API}/docs", wait_until="networkidle")
        await page.wait_for_timeout(2500)
        await page.screenshot(path=OUT / "swagger.png", full_page=True)

        # --- Prometheus targets and rules
        await page.goto("http://localhost:9090/targets", wait_until="networkidle")
        await page.wait_for_timeout(2500)
        await page.screenshot(path=OUT / "prometheus_targets.png")
        await page.goto("http://localhost:9090/rules", wait_until="networkidle")
        await page.wait_for_timeout(2500)
        await page.screenshot(path=OUT / "prometheus_rules.png", full_page=True)

        # --- Grafana (time ranges given as unix ms via argv-free defaults)
        for name, rng in GRAFANA_RANGES.items():
            await page.goto(f"http://localhost:3000/d/transit-pipeline/transit-pipeline?orgId=1&{rng}&kiosk",
                            wait_until="networkidle")
            await page.wait_for_timeout(7000)
            await page.screenshot(path=OUT / f"grafana_{name}.png", full_page=True)
        await b.close()


GRAFANA_RANGES = {"overview": "from=now-30m&to=now"}
for arg in sys.argv[2:]:                       # name=from_ms:to_ms
    n, r = arg.split("=")
    f, t = r.split(":")
    GRAFANA_RANGES[n] = f"from={f}&to={t}"

asyncio.run(main())
