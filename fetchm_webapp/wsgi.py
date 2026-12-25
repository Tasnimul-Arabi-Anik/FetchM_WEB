import threading

from app import create_app, keep_search_ready


app = create_app()
threading.Thread(target=keep_search_ready, name="search-ready", daemon=True).start()
