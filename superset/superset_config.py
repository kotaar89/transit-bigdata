import os

SECRET_KEY = os.environ.get("SUPERSET_SECRET_KEY", "transit-local-dev-secret-change-me-0123456789")
SQLALCHEMY_DATABASE_URI = "sqlite:////app/superset_home/superset.db"
FEATURE_FLAGS = {"DASHBOARD_NATIVE_FILTERS": True, "DASHBOARD_CROSS_FILTERS": True}
WTF_CSRF_ENABLED = True
WTF_CSRF_EXEMPT_LIST = ["superset.views.core.log", "superset.charts.data.api.data"]
BABEL_DEFAULT_LOCALE = "ru"
LANGUAGES = {"ru": {"flag": "ru", "name": "Русский"}, "en": {"flag": "us", "name": "English"}}

# Бесплатная подложка карт для Deck.gl без ключа Mapbox
DEFAULT_MAP_RENDERER = "maplibre"
DECKGL_BASE_MAP = [
    ["https://basemaps.cartocdn.com/gl/positron-gl-style/style.json", "Carto Light"],
    ["https://tile.openstreetmap.org/{z}/{x}/{y}.png", "OpenStreetMap"],
]
TALISMAN_ENABLED = False
