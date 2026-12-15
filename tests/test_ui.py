import re

import pytest


@pytest.mark.parametrize(("path", "media_type"), [
    ("/static/style.css", "text/css"),
    ("/static/app.js", "text/javascript"),
])
def test_order_page_serves_linked_assets(services, path, media_type):
    client = services.integrator.http
    page = client.get("/")
    assert page.status_code == 200
    assert page.headers["content-type"].startswith("text/html")
    assert re.search(r'<html\s+lang="ru"', page.text)
    assert 'id="order-form"' in page.text

    attribute = "href" if path.endswith(".css") else "src"
    assert f'{attribute}="{path}"' in page.text
    asset = client.get(path)
    assert asset.status_code == 200
    assert asset.headers["content-type"].split(";")[0] in {
        media_type, media_type.replace("text/javascript", "application/javascript"),
    }
    assert asset.text.strip()
