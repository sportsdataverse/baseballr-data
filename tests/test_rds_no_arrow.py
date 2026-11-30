"""The NCAA ``.rds`` writer must produce files that read in an R without ``arrow``.

arrow's default ALTREP strings survive ``saveRDS`` as references to arrow's ALTREP classes:
an R without arrow then reads zero-length character columns, and an R with arrow installed
loads it just to read the file. This writes a real ``.rds`` through ``rds.to_rds`` and reads it
in ``Rscript --vanilla`` without attaching arrow.
"""

from __future__ import annotations

import subprocess

import polars as pl
import pytest

from ncaa_baseball_data_build import rds

RSCRIPT = rds._find_rscript()

_CHECK = r"""
a <- commandArgs(trailingOnly = TRUE)
warned <- FALSE
d <- withCallingHandlers(readRDS(a[1]), warning = function(w) { warned <<- TRUE; invokeRestart("muffleWarning") })
stopifnot(!warned)
stopifnot(!"arrow" %in% loadedNamespaces())
stopifnot(is.data.frame(d), nrow(d) == 3L)
stopifnot(all(vapply(d, length, 1L) == nrow(d)))
stopifnot(identical(d$team, c("Arkansas", "LSU", NA)))
stopifnot(identical(nchar(d$team), c(8L, 3L, NA_integer_)))
stopifnot(identical(d$runs, c(3L, NA, 7L)))
stopifnot(is.list(d$scoring_runners), is.null(attributes(d$scoring_runners)))
stopifnot(identical(d$scoring_runners[[1]], c("Smith", "Jones")))
stopifnot(length(d$scoring_runners[[2]]) == 0L)
stopifnot(identical(d$scoring_runners[[3]], "Lee"))
cat("OK\n")
"""


def _has_arrow() -> bool:
    if RSCRIPT is None:
        return False
    r = subprocess.run([RSCRIPT, "-e", "cat(requireNamespace('arrow', quietly=TRUE))"], capture_output=True, text=True)
    return r.stdout.strip().endswith("TRUE")


@pytest.mark.skipif(not _has_arrow(), reason="needs Rscript with the arrow package to write the .rds")
def test_rds_reads_without_arrow(tmp_path):
    pq = tmp_path / "x.parquet"
    pl.DataFrame(
        {
            "team": ["Arkansas", "LSU", None],
            "runs": [3, None, 7],
            "scoring_runners": [["Smith", "Jones"], [], ["Lee"]],
        },
        schema={"team": pl.String, "runs": pl.Int32, "scoring_runners": pl.List(pl.String)},
    ).write_parquet(pq)
    out = rds.to_rds(pq, tmp_path / "x.rds", rscript=RSCRIPT)
    check = tmp_path / "check.R"
    check.write_text(_CHECK, encoding="utf-8")
    r = subprocess.run([RSCRIPT, "--vanilla", check.as_posix(), out.as_posix()], capture_output=True, text=True)
    assert r.returncode == 0 and "OK" in r.stdout, r.stderr
