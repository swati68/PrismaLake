def require_text(value):
    if not isinstance(value, str):
        raise ValueError("Expected text")
    return value
