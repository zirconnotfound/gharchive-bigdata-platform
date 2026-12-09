#!/usr/bin/env python3
"""Create or update the Trino connection, datasets, charts and dashboards through the Superset REST API.

Dashboards are defined in this file and applied idempotently (matched by dataset name, chart name, dashboard slug).
Standard library only. Usage: provision.py [--url http://localhost:8088] [--export superset/dashboards_export.zip]
"""
from __future__ import annotations

import argparse
import http.cookiejar
import json
import re
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
DATABASE_NAME = "Lakehouse (Trino)"
DATABASE_URI = "trino://superset@trino.serving.svc.cluster.local:8080/lake"
SCHEMA = "gold"


class Api:
    def __init__(self, url: str, password: str):
        self.url = url.rstrip("/")
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(http.cookiejar.CookieJar()))
        self.headers = {"Content-Type": "application/json", "Referer": self.url}
        token = self.call("POST", "/api/v1/security/login",
                          {"username": "admin", "password": password, "provider": "db"})["access_token"]
        self.headers["Authorization"] = f"Bearer {token}"
        self.headers["X-CSRFToken"] = self.call("GET", "/api/v1/security/csrf_token/")["result"]

    def raw(self, method: str, path: str, body: dict | None = None) -> bytes:
        req = urllib.request.Request(self.url + path, method=method, headers=self.headers,
                                     data=None if body is None else json.dumps(body).encode())
        try:
            with self.opener.open(req, timeout=180) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            raise RuntimeError(f"{method} {path}: HTTP {e.code} {e.read().decode(errors='replace')[:800]}") from None

    def call(self, method: str, path: str, body: dict | None = None) -> dict:
        return json.loads(self.raw(method, path, body))

    def find(self, resource: str, key: str, value: str) -> int | None:
        for item in self.call("GET", f"/api/v1/{resource}/?q=(page_size:100)")["result"]:
            if item.get(key) == value:
                return item["id"]
        return None

    def upsert(self, resource: str, key: str, value: str, create: dict, update: dict) -> int:
        found = self.find(resource, key, value)
        if found is None:
            return self.call("POST", f"/api/v1/{resource}/", create)["id"]
        self.call("PUT", f"/api/v1/{resource}/{found}", update)
        return found


# --------------------------------------------------------------------------------------------------- datasets
# name -> (virtual SQL or None for a physical gold table, time column or None)
DATASETS: dict[str, tuple[str | None, str | None]] = {
    "daily_type_activity": (None, "activity_date"),
    "daily_activity": (None, "activity_date"),
    "period_contributors": (None, "period_start"),
    "repo_segment_mix": (None, None),
    "growth_anomalies": (None, "week_start"),
    "repo_trajectory": (None, None),
    "v_hourly_activity": ("""
SELECT activity_date, event_hour,
       concat(CAST(day_of_week(activity_date) AS varchar), ' ',
              format_datetime(CAST(activity_date AS timestamp), 'EEE')) AS weekday,
       sum(events) AS events
FROM lake.gold.daily_type_activity
GROUP BY activity_date, event_hour""", "activity_date"),
    "v_concentration_week": ("""
SELECT c.period_start AS week_start, concat(c.entity, ' / ', c.population) AS series,
       c.entity, c.population, c.entities, c.gini, c.top1pct_share, c.top10pct_share
FROM lake.gold.concentration c
JOIN lake.gold.week_coverage w ON w.week_start = c.period_start
WHERE c.grain = 'week' AND w.is_full_week""", "week_start"),
    "v_issue_pr_weekly": ("""
SELECT i.*
FROM lake.gold.issue_pr_weekly i
JOIN lake.gold.week_coverage w ON w.week_start = i.week_start
WHERE w.is_full_week""", "week_start"),
    "v_growth_watch": ("""
SELECT CAST(week_start AS varchar) AS week, rank_in_week, repo_name, signal, score, stars, stars_baseline,
       human_contributors, human_contributors_baseline, no_prior_activity
FROM lake.gold.growth_anomalies""", None),
    "v_repo_weekly": ("""
SELECT g.week_start, t.repo_name, g.repo_id, g.stars, g.forks, g.human_contributors, g.human_events,
       g.prs_opened, g.prs_merged, g.issues_opened, g.issues_closed
FROM lake.gold.repo_weekly_growth g
JOIN lake.gold.repo_trajectory t ON t.repo_id = g.repo_id
WHERE g.is_full_week""", "week_start"),
    "v_community": ("""
SELECT format_datetime(CAST(month AS timestamp), 'yyyy-MM') AS month_label, month, repo_name, cdi, contributors,
       breadth, balance, interaction, retention, top_contributor_share, newcomer_share
FROM lake.gold.repo_community_monthly""", "month"),
    "v_community_distribution": ("""
SELECT format_datetime(CAST(month AS timestamp), 'yyyy-MM') AS month_label,
       format('%.2f', floor(cdi * 20) / 20) AS cdi_bin, count(*) AS repositories
FROM lake.gold.repo_community_monthly
WHERE cdi IS NOT NULL
GROUP BY 1, 2""", None),
}


# --------------------------------------------------------------------------------------------------- chart helpers
def metric(sql: str, label: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "label": label}


def where(sql: str) -> dict:
    return {"expressionType": "SQL", "sqlExpression": sql, "clause": "WHERE"}


def time_range(column: str) -> dict:
    # Lets the dashboard time-range filter apply to the chart.
    return {"expressionType": "SIMPLE", "clause": "WHERE", "subject": column, "operator": "TEMPORAL_RANGE",
            "comparator": "No filter"}


def big_number(m: dict, subheader: str, fmt: str = ",d", filters: list | None = None) -> dict:
    return {"viz_type": "big_number_total", "metric": m, "subheader": subheader, "y_axis_format": fmt,
            "adhoc_filters": filters or [], "header_font_size": 0.4, "subheader_font_size": 0.15}


def series(kind: str, x: str, metrics: list, groupby: list | None = None, fmt: str = "SMART_NUMBER",
           stack: bool = False, filters: list | None = None, temporal: bool = True, **extra) -> dict:
    p = {"viz_type": {"line": "echarts_timeseries_line", "bar": "echarts_timeseries_bar", "area": "echarts_area"}[kind],
         "x_axis": x, "metrics": metrics, "groupby": groupby or [],
         "adhoc_filters": (filters or []) + ([time_range(x)] if temporal else []),
         "row_limit": 10000, "y_axis_format": fmt, "show_legend": True, "legendType": "scroll", "rich_tooltip": True,
         "truncateYAxis": False, "x_axis_sort_asc": True}
    if temporal:
        p |= {"time_grain_sqla": "P1D", "x_axis_time_format": "%d %b"}
    if stack:
        p["stack"] = "Stack"
    return p | extra


def table(columns: list[str], order: list[tuple[str, bool]], limit: int, formats: dict[str, str] | None = None,
          filters: list | None = None, page: int = 20) -> dict:
    return {"viz_type": "table", "query_mode": "raw", "all_columns": columns,
            "order_by_cols": [json.dumps([c, asc]) for c, asc in order], "row_limit": limit,
            "server_pagination": False, "page_length": page, "include_search": True,
            "table_timestamp_format": "%Y-%m-%d", "adhoc_filters": filters or [],
            "column_config": {c: {"d3NumberFormat": f} for c, f in (formats or {}).items()}}


account = {"expressionType": "SQL", "label": "account",
           "sqlExpression": "CASE WHEN is_bot THEN 'automated' ELSE 'human' END"}

# --------------------------------------------------------------------------------------------------- dashboards
# A row is a list of items: ("chart name", dataset, width of 12, height, params, description) or ("md", width, height, text)
ECOSYSTEM = {
    "title": "GitHub Ecosystem Overview",
    "slug": "ecosystem-overview",
    "rows": [
        [("md", 12, 12,
          "Public GitHub events from GH Archive, **6 sampled hours per day**: counts describe the sampled hours, "
          "not complete days. *Human* excludes accounts whose login ends in `[bot]`. A *contributor* performed at "
          "least one push, pull-request, issue, comment, review, wiki or release event. Weekly charts show full weeks.")],
        [("Events observed", "daily_activity", 3, 24,
          big_number(metric("SUM(events)", "Events"), "in sampled archive hours"), "Deduplicated events."),
         ("Unique human contributors", "period_contributors", 3, 24,
          big_number(metric("MAX(contributors_exact)", "Contributors"), "exact count, whole period",
                     filters=[where("grain = 'period'")]), "Distinct non-bot actors with a contribution event."),
         ("Active repositories", "repo_segment_mix", 3, 24,
          big_number(metric("SUM(repos)", "Repositories"), "at least one event"), "Distinct repositories."),
         ("Automated-account share", "daily_activity", 3, 24,
          big_number(metric("1.0 - CAST(SUM(human_events) AS double) / SUM(events)", "Bot share"),
                     "of all events", ".1%"), "Share of events produced by accounts ending in [bot].")],
        [("Daily events: human and automated accounts", "daily_type_activity", 6, 50,
          series("bar", "activity_date", [metric("SUM(events)", "Events")], [account], stack=True), ""),
         ("Daily events by event type", "daily_type_activity", 6, 50,
          series("area", "activity_date", [metric("SUM(events)", "Events")], ["event_type"], stack=True), "")],
        [("Daily active repositories and contributors", "daily_activity", 6, 50,
          series("line", "activity_date", [metric("SUM(active_repos)", "Active repositories"),
                                           metric("SUM(contributors)", "Human contributors")]), ""),
         ("Mean events per sampled hour by weekday and hour (UTC)", "v_hourly_activity", 6, 50,
          {"viz_type": "heatmap_v2", "x_axis": "event_hour", "groupby": "weekday",
           "metric": metric("AVG(events)", "Mean events"), "adhoc_filters": [time_range("activity_date")],
           "row_limit": 1000, "sort_x_axis": "alpha_asc", "sort_y_axis": "alpha_asc", "normalize_across": "heatmap",
           "linear_color_scheme": "superset_seq_1", "show_legend": True, "y_axis_format": "SMART_NUMBER",
           "left_margin": "auto", "bottom_margin": "auto", "xscale_interval": 1, "yscale_interval": 1},
          "Each weekday-hour cell is the mean over the sampled dates that include the hour.")],
        [("Weekly concentration: Gini coefficient", "v_concentration_week", 6, 46,
          series("line", "week_start", [metric("MAX(gini)", "Gini")], ["series"], ".2f"),
          "Inequality of events across contributors or repositories (0 = equal, 1 = concentrated)."),
         ("Weekly concentration: share of events held by the top 1 %", "v_concentration_week", 6, 46,
          series("line", "week_start", [metric("MAX(top1pct_share)", "Top 1 % share")], ["series"], ".0%"), "")],
        [("Pull requests and issues per week (human authors)", "v_issue_pr_weekly", 4, 46,
          series("bar", "week_start", [metric("SUM(prs_opened)", "PRs opened"), metric("SUM(prs_merged)", "PRs merged"),
                                       metric("SUM(issues_opened)", "Issues opened")],
                 filters=[where("author_type = 'human'")]), ""),
         ("Pull-request merge rate by author type", "v_issue_pr_weekly", 4, 46,
          series("line", "week_start", [metric("MAX(merge_rate)", "Merge rate")], ["author_type"], ".0%"),
          "Merged pull requests as a share of closed pull requests."),
         ("Median minutes from opening to merge", "v_issue_pr_weekly", 4, 46,
          series("line", "week_start", [metric("MAX(median_hours_to_merge) * 60", "Median minutes")], ["author_type"],
                 ".1f"),
          "Median over pull requests merged in the week.")],
    ],
}

REPOSITORY = {
    "title": "Repositories and Community",
    "slug": "repository-community",
    "rows": [
        [("md", 12, 16,
          "**Growth watch list:** repository-weeks whose stars or human contributors rise far above the repository's "
          "mean of the previous 4 full weeks (z-score at least 4). A star-only signal is a candidate for manual "
          "review, not proof of organic growth. **Community Development Index (CDI):** monthly value in [0, 1] "
          "combining contributor breadth, balance of work, interaction and retention, for repositories with at least "
          "5 human contributors in the month. Filters: *Week* (watch list), *Repository* (weekly series), "
          "*Month* (CDI ranking).")],
        [("Growth watch list", "v_growth_watch", 8, 56,
          table(["week", "rank_in_week", "repo_name", "signal", "score", "stars", "stars_baseline",
                 "human_contributors", "human_contributors_baseline", "no_prior_activity"],
                [("week", False), ("rank_in_week", True)], 1000,
                {"score": ".1f", "stars_baseline": ".1f", "human_contributors_baseline": ".1f"}),
          "Ranked by score within the week."),
         ("Growth anomalies per week by signal", "growth_anomalies", 4, 56,
          series("bar", "week_start", [metric("COUNT(*)", "Repository-weeks")], ["signal"], stack=True), "")],
        [("Star-growth trajectory classes", "repo_trajectory", 4, 52,
          {"viz_type": "pie", "groupby": ["pattern"], "metric": metric("COUNT(*)", "Repositories"), "donut": True,
           "label_type": "percent", "show_legend": True, "number_format": ",d", "adhoc_filters": [],
           "row_limit": 10}, "Repositories with at least 100 stars in full weeks."),
         ("Repositories by stars and trajectory", "repo_trajectory", 8, 52,
          table(["repo_name", "pattern", "stars", "peak_week_stars", "peak_share", "first_half_stars",
                 "second_half_stars", "forks"], [("stars", False)], 3000, {"peak_share": ".0%"}), "")],
        [("Selected repository: weekly stars and forks", "v_repo_weekly", 4, 46,
          series("bar", "week_start", [metric("SUM(stars)", "Stars"), metric("SUM(forks)", "Forks")]), ""),
         ("Selected repository: weekly human contributors", "v_repo_weekly", 4, 46,
          series("line", "week_start", [metric("SUM(human_contributors)", "Human contributors")]), ""),
         ("Selected repository: weekly pull requests and issues", "v_repo_weekly", 4, 46,
          series("line", "week_start", [metric("SUM(prs_opened)", "PRs opened"), metric("SUM(prs_merged)", "PRs merged"),
                                        metric("SUM(issues_opened)", "Issues opened"),
                                        metric("SUM(issues_closed)", "Issues closed")]), "")],
        [("Community Development Index ranking", "v_community", 12, 56,
          table(["month_label", "repo_name", "cdi", "contributors", "breadth", "balance", "interaction", "retention",
                 "top_contributor_share", "newcomer_share"], [("cdi", False)], 5000,
                {"cdi": ".3f", "breadth": ".2f", "balance": ".2f", "interaction": ".2f", "retention": ".2f",
                 "top_contributor_share": ".0%", "newcomer_share": ".0%"},
                filters=[where("contributors >= 20"), where("cdi IS NOT NULL")]),
          "Repositories with at least 20 human contributors in the month.")],
        [("Community Development Index distribution", "v_community_distribution", 6, 46,
          series("bar", "cdi_bin", [metric("SUM(repositories)", "Repositories")], ["month_label"], temporal=False),
          "Lower bound of each 0.05-wide bin. Months without a previous month have no index."),
         ("Community components by month (mean)", "v_community", 6, 46,
          series("bar", "month_label", [metric("AVG(breadth)", "Breadth"), metric("AVG(balance)", "Balance"),
                                        metric("AVG(interaction)", "Interaction"),
                                        metric("AVG(retention)", "Retention")], fmt=".2f", temporal=False), "")],
        [("Repository activity segments", "repo_segment_mix", 12, 50,
          table(["size_tier", "owner_type", "automation", "repos", "events", "pushes", "prs_opened", "prs_merged",
                 "issues_opened", "stars", "forks"], [("size_tier", True), ("owner_type", True)], 50, page=20),
          "Repositories grouped by event volume, owner type and share of automated events.")],
    ],
}


def select_filter(fid: str, name: str, dataset: int, column: str, targets: list[int], all_ids: list[int],
                  default: str | None, multi: bool, required: bool, newest_first: bool = False,
                  search_all: bool = False) -> dict:
    mask: dict = {"extraFormData": {}, "filterState": {}}
    if default is not None:
        mask = {"extraFormData": {"filters": [{"col": column, "op": "IN", "val": [default]}]},
                "filterState": {"value": [default]}}
    return {"id": f"NATIVE_FILTER-{fid}", "name": name, "type": "NATIVE_FILTER", "filterType": "filter_select",
            "targets": [{"datasetId": dataset, "column": {"name": column}}],
            "controlValues": {"multiSelect": multi, "enableEmptyFilter": required, "defaultToFirstItem": False,
                              "inverseSelection": False, "searchAllOptions": search_all,
                              "sortAscending": not newest_first},
            "defaultDataMask": mask, "cascadeParentIds": [], "chartsInScope": targets,
            "scope": {"rootPath": ["ROOT_ID"], "excluded": [i for i in all_ids if i not in targets]}}


def time_filter(targets: list[int], all_ids: list[int]) -> dict:
    return {"id": "NATIVE_FILTER-period", "name": "Period", "type": "NATIVE_FILTER", "filterType": "filter_time",
            "targets": [{}], "controlValues": {}, "defaultDataMask": {"extraFormData": {}, "filterState": {}},
            "cascadeParentIds": [], "chartsInScope": targets,
            "scope": {"rootPath": ["ROOT_ID"], "excluded": [i for i in all_ids if i not in targets]}}


def layout(spec: dict, charts: dict[str, int]) -> dict:
    pos: dict = {"DASHBOARD_VERSION_KEY": "v2",
                 "ROOT_ID": {"type": "ROOT", "id": "ROOT_ID", "children": ["GRID_ID"]},
                 "GRID_ID": {"type": "GRID", "id": "GRID_ID", "children": [], "parents": ["ROOT_ID"]},
                 "HEADER_ID": {"type": "HEADER", "id": "HEADER_ID", "meta": {"text": spec["title"]}}}
    for r, row in enumerate(spec["rows"]):
        row_id = f"ROW-{r}"
        pos["GRID_ID"]["children"].append(row_id)
        pos[row_id] = {"type": "ROW", "id": row_id, "children": [], "parents": ["ROOT_ID", "GRID_ID"],
                       "meta": {"background": "BACKGROUND_TRANSPARENT"}}
        for c, item in enumerate(row):
            parents = ["ROOT_ID", "GRID_ID", row_id]
            if item[0] == "md":
                node = f"MARKDOWN-{r}-{c}"
                pos[node] = {"type": "MARKDOWN", "id": node, "children": [], "parents": parents,
                             "meta": {"width": item[1], "height": item[2], "code": item[3]}}
            else:
                name, _, width, height = item[:4]
                node = f"CHART-{charts[name]}"
                pos[node] = {"type": "CHART", "id": node, "children": [], "parents": parents,
                             "meta": {"chartId": charts[name], "width": width, "height": height, "sliceName": name}}
            pos[row_id]["children"].append(node)
    return pos


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--url", default="http://localhost:8088")
    ap.add_argument("--export", default="")
    a = ap.parse_args()
    env = (ROOT / "data" / "secrets" / "superset.env").read_text(encoding="utf-8")
    api = Api(a.url, re.search(r"^SUPERSET_ADMIN_PASSWORD=(\S+)$", env, re.M).group(1))

    db_body = {"database_name": DATABASE_NAME, "sqlalchemy_uri": DATABASE_URI, "expose_in_sqllab": True,
               "allow_dml": False}
    db = api.upsert("database", "database_name", DATABASE_NAME, db_body, db_body)

    datasets: dict[str, int] = {}
    for name, (sql, time_col) in DATASETS.items():
        sql = sql.strip() if sql else None
        found = api.find("dataset", "table_name", name)
        if found is None:
            body = {"database": db, "schema": SCHEMA, "table_name": name} | ({"sql": sql} if sql else {})
            found = api.call("POST", "/api/v1/dataset/", body)["id"]
        elif sql:
            api.call("PUT", f"/api/v1/dataset/{found}", {"sql": sql})
        api.call("PUT", f"/api/v1/dataset/{found}/refresh")  # pick up column changes
        if time_col:
            api.call("PUT", f"/api/v1/dataset/{found}", {"main_dttm_col": time_col})
        datasets[name] = found
    print(f"datasets: {len(datasets)}")

    def scalar(sql: str) -> str | None:
        data = api.call("POST", "/api/v1/sqllab/execute/", {"database_id": db, "sql": sql, "schema": SCHEMA,
                                                            "runAsync": False})["data"]
        return next(iter(data[0].values())) if data else None

    defaults = {
        "week": scalar("SELECT CAST(max(week_start) AS varchar) AS v FROM lake.gold.growth_anomalies"),
        # Most-starred repository that also has an active contributor community, so that every series has data.
        "repo": scalar("SELECT t.repo_name AS v FROM lake.gold.repo_trajectory t "
                       "LEFT JOIN (SELECT repo_id, max(contributors) AS c FROM lake.gold.repo_community_monthly "
                       "GROUP BY repo_id) m ON m.repo_id = t.repo_id "
                       "ORDER BY coalesce(m.c, 0) >= 20 DESC, t.stars DESC, t.repo_id LIMIT 1"),
        "month": scalar("SELECT format_datetime(CAST(max(month) AS timestamp), 'yyyy-MM') AS v "
                        "FROM lake.gold.repo_community_monthly WHERE cdi IS NOT NULL"),
    }

    dashboard_ids = []
    for spec in (ECOSYSTEM, REPOSITORY):
        body = {"dashboard_title": spec["title"], "slug": spec["slug"], "published": True}
        dash = api.upsert("dashboard", "slug", spec["slug"], body, body)
        dashboard_ids.append(dash)
        charts: dict[str, int] = {}
        for item in (i for row in spec["rows"] for i in row if i[0] != "md"):
            name, dataset, _, _, params, description = item
            ds = datasets[dataset]
            chart = {"slice_name": name, "viz_type": params["viz_type"], "datasource_id": ds,
                     "datasource_type": "table", "description": description, "dashboards": [dash],
                     "params": json.dumps(params | {"datasource": f"{ds}__table"})}
            charts[name] = api.upsert("chart", "slice_name", name, chart, chart)
        ids = list(charts.values())
        for old in api.call("GET", f"/api/v1/dashboard/{dash}/charts")["result"]:
            if old["id"] not in ids:
                api.raw("DELETE", f"/api/v1/chart/{old['id']}")

        def by_prefix(prefix: str) -> list[int]:
            return [i for n, i in charts.items() if n.startswith(prefix)]

        if spec is ECOSYSTEM:
            temporal = [charts[i[0]] for row in spec["rows"] for i in row
                        if i[0] != "md" and any(f.get("operator") == "TEMPORAL_RANGE" for f in i[4]["adhoc_filters"])]
            filters = [time_filter(temporal, ids)]
        else:
            filters = [
                select_filter("week", "Week", datasets["v_growth_watch"], "week", by_prefix("Growth watch list"), ids,
                              defaults["week"], multi=False, required=False, newest_first=True),
                select_filter("repo", "Repository", datasets["v_repo_weekly"], "repo_name",
                              by_prefix("Selected repository"), ids, defaults["repo"], multi=False, required=True,
                              search_all=True),  # more values than one option page holds
                select_filter("month", "Month", datasets["v_community"], "month_label",
                              by_prefix("Community Development Index ranking"), ids, defaults["month"],
                              multi=False, required=False, newest_first=True),
            ]
        meta = {"native_filter_configuration": filters, "color_scheme": "supersetColors",
                "cross_filters_enabled": False, "refresh_frequency": 0}
        api.call("PUT", f"/api/v1/dashboard/{dash}",
                 {"position_json": json.dumps(layout(spec, charts)), "json_metadata": json.dumps(meta)})
        print(f"dashboard {a.url}/superset/dashboard/{spec['slug']}/ : {len(charts)} charts, {len(filters)} filters")
    print("filter defaults:", defaults)

    if a.export:
        q = "!(" + ",".join(map(str, dashboard_ids)) + ")"
        Path(a.export).write_bytes(api.raw("GET", f"/api/v1/dashboard/export/?q={q}"))
        print(f"export written: {a.export}")


if __name__ == "__main__":
    main()
