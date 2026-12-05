def read_text(path):
    try:
        return path.read_text()
    except Exception:
        return None
