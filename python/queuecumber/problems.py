class Problem(Exception):
    def __init__(self, status: int, code: str):
        self.status = status
        self.code = code


def require(test, status=422, code="INVALID_REQUEST"):
    if not test:
        raise Problem(status, code)
