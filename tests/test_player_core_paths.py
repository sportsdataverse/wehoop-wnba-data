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
      identical(e[[2]], as.name("player_core_paths"))) eval(e)
}
writeLines(unlist(player_core_paths(2026L)))
""",
        encoding="utf-8",
    )
    script = ROOT / "R/espn_wnba_16_player_core_creation.R"
    resolved = subprocess.check_output(
        ["Rscript", str(driver), str(script)], cwd=tmp_path, text=True
    )
    assert resolved.splitlines() == [
        "wnba/player_core/rds/player_core_2026.rds",
        "wnba/player_core/parquet/player_core_2026.parquet",
        "wnba/player_core/wnba_player_core_in_data_repo.csv",
    ]
