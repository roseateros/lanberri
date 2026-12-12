# LanBerri data

Daily build of the open job data used by the LanBerri Android app (unofficial, not affiliated with any public employment service).

- `data/build-data.mjs` downloads and normalises open data from SOC (Catalonia), ECYL (Castilla y León), Open Data Euskadi and the BOE.
- GitHub Actions runs it every day and publishes `v1/jobs.json`, `v1/public.json` and `v1/meta.json` together with the website in `site/` to GitHub Pages.

Each source keeps its own licence (see `v1/meta.json`).
