def safe_lower(w):
    if w is None:
        return None
    if not isinstance(w, str):
        w = str(w)
    try:
        return w.lower()
    except Exception:
        return None