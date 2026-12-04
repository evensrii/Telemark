# Datawrapper API reference (v3)

Compiled 2026-12-03 from https://www.datawrapper.de/developer/getting-started and the API reference it links to,
plus what the migration scripts verified against the live API. "(checked)" = used successfully from this repo.
Everything else is from the docs only.

- Base URL: `https://api.datawrapper.de/v3`
- Auth: header `Authorization: Bearer <token>`. Token: `DATAWRAPPER_CREATE_TOKEN` in `Python/token.env`.
  Scopes are chosen when the token is made (app.datawrapper.de/account/api-tokens): `chart:read`, `chart:write`,
  `folder:read`, `folder:write`, ... Publishing needs `chart:read` + `chart:write`.
- Server-side only (no CORS). Errors: 400 bad payload, 401 bad token, 403 no access, 404 not found, 409 conflict.
- Rate limits: not documented. Billing quotas exist per plan (free tier: 500 creates, 1 000 publishes,
  3 000 exports a month). `dw.py` logs every call to `Python/Log/datawrapper_api_calls.log`.
- Team: "Team analyse", id `uO8buCc4` (checked).

## Charts

| What | Call | Notes |
|---|---|---|
| Check token | `GET /me` | (checked) |
| Teams | `GET /teams` | `list[].id`, `list[].name` (checked) |
| Create | `POST /charts` | body `title`, `type`, `organizationId` (team id), `folderId`, `language`, `theme`, `metadata`, `externalData`. Returns `id` (5 chars). (checked) |
| Get | `GET /charts/{id}` | full chart incl. `metadata`, `folderId`, `publishedAt`, `publicUrl`, `publicVersion`, `lastEditStep` (5 = published) (checked) |
| List | `GET /charts` | query `teamId`, `folderId`, `search` (title), `published`, `authorId`, `order`, `orderBy` (`lastModifiedAt`, `createdAt`, `title`, ...), `limit` (1–500, default 100), `offset`, `expand=true` (adds metadata). Returns `{list, total, next}` (checked) |
| Update | `PATCH /charts/{id}` | partial: only the keys sent change; `metadata` is merged. Also `title`, `type`, `language`, `theme`, `folderId` (moving to a folder this way works, checked) |
| Bulk move | `PATCH /charts` | body `{"ids": [...], "patch": {"folderId": n}}` (docs only) |
| Upload data | `PUT /charts/{id}/data` | `Content-Type: text/csv`, raw CSV; empty response (checked) |
| Read data | `GET /charts/{id}/data` | the CSV as text (checked) |
| Refresh external data | `POST /charts/{id}/data/refresh` | fetch the linked CSV now (checked) |
| Upload asset | `PUT /charts/{id}/assets/{id}.map.json` | custom basemap for choropleth maps (checked) |
| Copy | `POST /charts/{id}/copy` | returns the new chart (checked during migration) |
| Publish | `POST /charts/{id}/publish` | afterwards `GET /charts/{id}` has `publicUrl` and `metadata.publish.embed-codes` (`embed-method-responsive`, `embed-method-iframe`) |
| Unpublish | `POST /charts/{id}/unpublish` | docs sidebar only |
| Export | `GET /charts/{id}/export/png` | query `unit=px`, `width`, `height` (`auto` avoids empty space), `zoom` (default 2), `plain=true` (no header/footer), `borderWidth`, `transparent`. PDF/SVG need a paid plan |
| Delete | `DELETE /charts/{id}` | moves to trash (`/charts/{id}/restore` exists). Never without the user's confirmation |

## Folders

`GET /folders` (checked): `{"list": [{"type": "user", "id": <user id>, "charts": [...], "folders": [...]},
{"type": "team", "id": "uO8buCc4", "name": "Team analyse", "charts": [...], "folders": [{"id": 458529, "name":
"01_Befolkning", "charts": [...], "folders": [...]}, ...]}]}`. Also `POST /folders`, `/folders/{id}`, `/folders/move`
(docs sidebar only; bodies not checked). `python dw.py folders` prints the tree.

## Live data and publishing

- Live CSV: `metadata.data.upload-method = "external-data"`, `metadata.data.external-data = <raw GitHub URL>`,
  `use-datawrapper-cdn = true`. Datawrapper refreshes it by itself **only after the chart has been published once**;
  before that, call `/data/refresh`.
- A published chart picks up new data without republishing, but **changes to title, text or styling are only visible
  to readers after a republish**.
- The public URL is `https://datawrapper.dwcdn.net/{id}/{version}/`; the editor is
  `https://app.datawrapper.de/chart/{id}/visualize`.

## Visualization type ids

`d3-lines`, `multiple-lines`, `d3-area`, `column-chart`, `grouped-column-chart`, `stacked-column-chart`,
`multiple-columns`, `d3-bars`, `d3-bars-grouped`, `d3-bars-stacked`, `d3-bars-split`, `d3-bars-bullet`,
`d3-arrow-plot`, `d3-dot-plot`, `d3-range-plot`, `d3-scatter-plot`, `dual-axis`, `waterfall`, `d3-pies`,
`d3-donuts`, `d3-multiple-pies`, `d3-multiple-donuts`, `election-donut-chart`, `tables`, `d3-maps-choropleth`,
`d3-maps-symbols`, `locator-map`.

Only the types in `Datawrapper/Formateringsregler/README.md` have house rules. For other types, find property names by
making one chart in the editor and reading it back with `python dw.py get <id> --full`.
