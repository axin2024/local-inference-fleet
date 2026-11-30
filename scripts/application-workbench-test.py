"""Exercise key issuance and owner handoff through the workbench."""

import os
from pathlib import Path

from playwright.sync_api import expect, sync_playwright


def login(page, origin, role):
    page.goto(origin)
    page.locator("#credential").fill(os.environ[f"FLEET_APPLICATION_TEST_{role}"])
    page.locator("#connect button").click()
    expect(page.locator("#scope")).to_contain_text("managed-fixture")
    page.get_by_role("button", name="应用与密钥").click()


with sync_playwright() as playwright:
    browser = playwright.chromium.launch(channel="chrome", headless=True)
    admin = browser.new_page(viewport={"width": 1440, "height": 1000})
    admin.on("dialog", lambda dialog: dialog.accept())
    origin = os.environ["FLEET_APPLICATION_TEST_ORIGIN"]
    login(admin, origin, "ADMIN")
    admin.locator("#app-new").click()
    admin.locator("#app-name").fill("browser-demo")
    admin.locator("#app-owner").fill("builder")
    admin.locator("#app-class").fill("interactive")
    admin.locator("#app-models").fill("m1")
    admin.locator("#app-limit").fill("100")
    admin.locator("#app-config button").click()
    expect(admin.locator("#app-revision")).to_contain_text("修订 1")
    admin.locator("#app-key-form button").click()
    expect(admin.locator("#app-issued-token")).to_contain_text("lif_")
    key = admin.locator("#app-issued-token").inner_text()
    admin.locator("#app-hide-key").click()
    expect(admin.locator("#app-issued-token")).to_be_empty()
    expect(admin.locator("#app-keys")).to_contain_text(key[-8:])

    owner = browser.new_page(viewport={"width": 390, "height": 844}, is_mobile=True, has_touch=True)
    login(owner, origin, "OWNER")
    owner.locator("#app-select").select_option("browser-demo")
    expect(owner.locator("#app-example")).to_contain_text("curl -N")
    expect(owner.locator("#app-example")).to_contain_text("普通调用")
    expect(owner.locator("#app-config")).to_be_hidden()
    owner.locator("#app-try-key").fill(key)
    owner.locator("#app-try-prompt").fill("test")
    owner.locator("#app-try-limit").fill("8")
    owner.locator("#app-try-run").click()
    expect(owner.locator("#app-try-result")).to_contain_text("fixture result")
    expect(owner.locator("#app-try-status")).to_contain_text("已收到完整响应")
    expect(owner.locator("#app-try-key")).to_be_empty()
    expect(owner.locator("#app-requests")).to_contain_text("m1-build-7")
    expect(owner.locator("#app-requests")).to_contain_text("33 / 7")
    expect(owner.locator("#app-budget")).to_contain_text("可用 60")
    assert owner.evaluate("document.documentElement.scrollWidth === innerWidth"), "mobile page overflows"
    evidence = os.environ.get("FLEET_APPLICATION_TEST_EVIDENCE")
    if evidence:
        owner.screenshot(path=Path(evidence) / "application-mobile.png", full_page=True)
        admin.screenshot(path=Path(evidence) / "application-desktop.png", full_page=True)
    browser.close()
    print("Desktop admin and mobile owner completed issuance, data-plane stream and settled request readback.")
