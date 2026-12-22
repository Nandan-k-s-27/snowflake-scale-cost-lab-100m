from pathlib import Path


def sql_path(path: Path) -> str:
    """Escape a path inside a DuckDB SQL string, allowing only our file glob."""
    base = path.parent if path.name == '*.parquet' else path
    if any(c in base.resolve().as_posix() for c in '*?[]'):
        raise ValueError(f"Unsupported wildcard in path: {base}")
    return path.as_posix().replace("'", "''")
