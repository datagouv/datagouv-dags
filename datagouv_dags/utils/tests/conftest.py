import pytest
import requests


def make_response(status_code: int, text: str = "", content_type: str | None = None):
    response = requests.Response()
    response.status_code = status_code
    response._content = text.encode("utf-8")
    if content_type:
        response.headers["Content-Type"] = content_type
    return response


class FakeSession:
    """Requests-compatible session replaying a fixed list of results.

    Accepts responses or exceptions; each ``request()`` pops the next one.
    """

    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = 0
        self.headers = {}

    def request(self, method, url, **kwargs):
        self.calls += 1
        result = self._responses.pop(0)
        if isinstance(result, Exception):
            raise result
        return result


@pytest.fixture
def response():
    return make_response


@pytest.fixture
def fake_session():
    return FakeSession
