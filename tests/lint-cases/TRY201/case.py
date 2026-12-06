def close(handle):
    try:
        handle.close()
    except OSError as error:
        raise error
