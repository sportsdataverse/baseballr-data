"""Parquet -> ``.rds`` conversion for release assets, via a shelled-out ``Rscript``.

``.rds`` is R-native; there is no reliable pure-Python writer for it (``pyreadr``
cannot read parquet and is not a dependency here). This module shells out to
``Rscript`` and uses R's ``arrow`` package (``arrow::read_parquet`` ->
``saveRDS``) to do the conversion. The written ``.rds`` holds plain R vectors and
lists only (no arrow ALTREP references), so it reads in an R without ``arrow``.

Rscript resolution order: env ``SDV_RSCRIPT``, then env ``RSCRIPT``, then
``shutil.which("Rscript")`` (the PATH R), then a newest-first scan of
``C:/Program Files/R/R-*/bin/Rscript.exe``. Not every R install here has
``arrow`` -- if the resolved Rscript lacks it, ``to_rds`` raises with the
captured stderr. Override with ``SDV_RSCRIPT=/path/to/Rscript.exe`` to pick a
specific install.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

# arrow reads strings as ALTREP vectors by default; saveRDS keeps them as references to
# arrow's ALTREP classes, so an R without arrow reads zero-length character columns (and
# one with arrow loads it just to read the file). Turn ALTREP off and rebuild every column
# as a plain R vector, and every arrow list column (arrow_list / arrow_large_list,
# vctrs_list_of) as a plain list, so the .rds needs nothing but base R.
_R_ONELINER = (
    "options(arrow.use_altrep = FALSE); a <- commandArgs(trailingOnly=TRUE); "
    "d <- as.data.frame(arrow::read_parquet(a[1])); "
    "for (n in names(d)) { x <- d[[n]]; "
    "if (is.list(x)) { x <- lapply(x, function(e) if (is.null(e)) NULL else as.vector(unclass(e))); "
    "attributes(x) <- NULL; d[[n]] <- x } "
    "else if (is.character(x)) d[[n]] <- as.character(c(x, NA_character_))[seq_along(x)] }; "
    "attr(d, 'row.names') <- .set_row_names(nrow(d)); saveRDS(d, a[2])"
)


def _find_rscript() -> "str | None":
    """Resolve an ``Rscript`` executable: env overrides, then PATH, then a scan."""
    for env_var in ("SDV_RSCRIPT", "RSCRIPT"):
        val = os.environ.get(env_var)
        if val and Path(val).exists():
            return val

    on_path = shutil.which("Rscript")
    if on_path:
        return on_path

    candidates = sorted(Path("C:/Program Files/R").glob("R-*/bin/Rscript.exe"), reverse=True)
    for candidate in candidates:
        if candidate.exists():
            return str(candidate)

    return None


def to_rds(
    parquet_path: "str | Path", rds_path: "str | Path", *, rscript: "str | None" = None
) -> Path:
    """Convert a parquet file to ``.rds`` via ``Rscript`` + R's ``arrow`` package.

    Raises ``RuntimeError`` if no Rscript is found, or if the conversion fails
    (e.g. R's ``arrow`` package is missing) -- the R stderr is included.
    """
    resolved = rscript or _find_rscript()
    if resolved is None:
        raise RuntimeError("Rscript not found; set SDV_RSCRIPT")

    rds_path = Path(rds_path)
    rds_path.parent.mkdir(parents=True, exist_ok=True)

    result = subprocess.run(
        [
            resolved,
            "-e",
            _R_ONELINER,
            Path(parquet_path).as_posix(),
            rds_path.as_posix(),
        ],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        raise RuntimeError(f"Rscript conversion failed (exit {result.returncode}): {result.stderr}")
    return rds_path
