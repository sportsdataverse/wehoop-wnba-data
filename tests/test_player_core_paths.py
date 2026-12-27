"""Resolve the R stage's filenames without running its network or publishing steps."""

import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_r_player_core_paths(tmp_path):
    driver = tmp_path / "paths.R"
    driver.write_text(
        """
for (e in parse(file = commandArgs(TRUE)[1])) {
  if (is.call(e) && identical(e[[1]], as.name("<-")) &&
      as.character(e[[2]])[1] %in% c("player_core_paths", "publish_player_core")) eval(e)
}
paths <- player_core_paths(2026L)
writeLines(unlist(paths))
payload <- readLines(commandArgs(TRUE)[2], warn = FALSE)
stage <- function(files) {
  for (file in files) writeLines(payload, file)
}
fails <- function() stop("failed upload")
stopifnot(inherits(try(publish_player_core(paths, stage, fails), silent = TRUE), "try-error"))
stopifnot(!any(file.exists(unlist(paths))))
publish_player_core(paths, stage, function() invisible(NULL))
for (file in paths) stopifnot(identical(readLines(file), payload))
for (file in paths) writeLines("previous", file)
stopifnot(inherits(try(publish_player_core(paths, stage, fails), silent = TRUE), "try-error"))
for (file in paths) stopifnot(identical(readLines(file), "previous"))
stopifnot(!length(Sys.glob(".player-core-*")))
# Fail the last promotion, then simulate a locked new manifest. The RDS
# must still be restored and the scratch directory retained for recovery.
invisible(file.remove(paths$manifest))
file.rename <- function(from, to) {
  if (identical(to, paths$parquet)) return(FALSE)
  base::file.rename(from, to)
}
file.remove <- function(...) FALSE
fail <- try(publish_player_core(paths, stage, function() invisible(NULL)), silent = TRUE)
stopifnot(inherits(fail, "try-error"), identical(readLines(paths$rds), "previous"))
stopifnot(length(Sys.glob(".player-core-*")) == 1L)
""",
        encoding="utf-8",
    )
    script = ROOT / "R/espn_wnba_16_player_core_creation.R"
    resolved = subprocess.check_output(
        [
            "Rscript",
            str(driver),
            str(script),
            str(ROOT / "tests/fixtures/raw/wnba/player_core/json/869.json"),
        ],
        cwd=tmp_path,
        text=True,
    )
    assert resolved.splitlines() == [
        "wnba/player_core/rds/player_core_2026.rds",
        "wnba/player_core/parquet/player_core_2026.parquet",
        "wnba/player_core/wnba_player_core_in_data_repo.csv",
    ]
