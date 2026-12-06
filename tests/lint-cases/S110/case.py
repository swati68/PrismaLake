def close_quietly(handle):
    try:
        handle.close()
    except Exception:
        pass
