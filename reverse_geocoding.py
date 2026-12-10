import requests
from urllib3.util.retry import Retry


def session_with_retry() -> requests.Session:
    """Create HTTP sessions with retry strategy

    Returns:
        requests.Session: Session with retry strategy
    """
    session = requests.Session()
    retry = Retry(
        total=5,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["GET"],
    )
    adapter = requests.adapters.HTTPAdapter(
        max_retries=retry, pool_connections=10, pool_maxsize=20
    )
    session.mount("https://", adapter)
    return session
