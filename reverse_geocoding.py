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


def get_location(
    api_url: str, api_key: str, lat: float, long: float, session: requests.Session
) -> dict:
    """Get location from the given latitude and longitude with Google Maps API v4

    Args:
        api_url (str): API URL of Google Geocoding API
        api_key (str): API Key access for Geocoding API
        lat (float): Latitude
        long (float): Longitude
        session (requests.Session): Session with retry strategy

    Returns:
        list[dict]: Query results from the given latitude and longitude
    """
    headers = {
        "X-Goog-Api-Key": api_key,
        "X-Goog-FieldMask": "results.addressComponents",
        "Content-Type": "application/json",
    }
    params = {
        "location.latitude": lat,
        "location.longitude": long,
        "languageCode": "id",
        "granularity": "ROOFTOP",
    }
    response = session.get(api_url, headers=headers, params=params, timeout=(5, 10))
    response.raise_for_status()
    return response.json()
