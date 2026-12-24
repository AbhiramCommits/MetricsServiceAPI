from functools import lru_cache
from pathlib import Path


@lru_cache
def read_sql(name: str) -> str:
    return (Path(__file__).parent / name).read_text()
