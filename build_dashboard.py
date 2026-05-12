"""Build the Lakeview dashboard JSON for Zepto Workflow Jobs Insights."""
import json, pathlib

TABLE = "users.bhimashankar_gundad.vw_zepto_wf_jobs_fy2026"

# -------- Parameter pattern: filter_clause used in every dataset ---------
FILTER = (
    "  AND (array_contains(:customer_filter, 'ALL') "
    "OR array_contains(:customer_filter, customer_name)) "
    "  AND job_date BETWEEN :start_date AND :end_date "
)
# Parameters block used on every dataset
PARAMS = [
    {
        "displayName": "customer_filter",
        "keyword": "customer_filter",
        "dataType": "STRING",
        "complexType": "MULTI",
        "defaultSelection": {
            "values": {
                "dataType": "STRING",
                "values": [{"value": "ALL"}]
            }
        }
    },
    {
        "displayName": "start_date",
        "keyword": "start_date",
        "dataType": "DATE",
        "defaultSelection": {
            "values": {"dataType": "DATE", "values": [{"value": "2026-03-15"}]}
        }
    },
    {
        "displayName": "end_date",
        "keyword": "end_date",
        "dataType": "DATE",
        "defaultSelection": {
            "values": {"dataType": "DATE", "values": [{"value": "2026-04-19"}]}
        }
    },
]

# ---------------- DATASETS ----------------
datasets = []

def ds(name, display, lines):
    datasets.append({
        "name": name,
        "displayName": display,
        "queryLines": lines,
        "parameters": PARAMS,
    })

ds("ds_kpis", "KPI aggregate", [
    "SELECT ",
    "  COUNT(*) AS total_jobs, ",
    "  SUM(CASE WHEN status_group='success' THEN 1 ELSE 0 END) AS successful_jobs, ",
    "  SUM(CASE WHEN status_group='failure' THEN 1 ELSE 0 END) AS failed_jobs, ",
    "  ROUND(100.0*SUM(CASE WHEN status_group='success' THEN 1 ELSE 0 END)/NULLIF(COUNT(*),0),2) AS success_rate_pct, ",
    "  AVG(wallclocktimeinseconds) AS avg_runtime_sec, ",
    "  SUM(revenue) AS total_revenue, ",
    "  AVG(revenue) AS avg_revenue_per_job ",
    f"FROM {TABLE} ",
    "WHERE 1=1 ",
    FILTER,
])

ds("ds_cluster_avail", "Jobs by cluster availability", [
    "SELECT COALESCE(clusterAvailability,'Unknown') AS cluster_availability, ",
    "       COUNT(*) AS job_count ",
    f"FROM {TABLE} ",
    "WHERE 1=1 ",
    FILTER,
    "GROUP BY 1 ORDER BY job_count DESC LIMIT 20 ",
])

ds("ds_spark_version", "Jobs by Spark version", [
    "SELECT COALESCE(sparkVersion,'Unknown') AS spark_version, ",
    "       COUNT(*) AS job_count ",
    f"FROM {TABLE} ",
    "WHERE 1=1 ",
    FILTER,
    "GROUP BY 1 ORDER BY job_count DESC LIMIT 30 ",
])

ds("ds_spill_buckets", "Disk-spill distribution", [
    "SELECT spill_bucket, MIN(bucket_order) AS bucket_order, COUNT(*) AS job_count ",
    "FROM ( ",
    "  SELECT ",
    "    CASE ",
    "      WHEN MbytesDiskSpilled IS NULL OR MbytesDiskSpilled=0 THEN '0 MB (no spill)' ",
    "      WHEN MbytesDiskSpilled<=100 THEN '0-100 MB' ",
    "      WHEN MbytesDiskSpilled<=500 THEN '100-500 MB' ",
    "      WHEN MbytesDiskSpilled<=1000 THEN '500 MB - 1 GB' ",
    "      WHEN MbytesDiskSpilled<=10000 THEN '1-10 GB' ",
    "      ELSE '>10 GB' ",
    "    END AS spill_bucket, ",
    "    CASE ",
    "      WHEN MbytesDiskSpilled IS NULL OR MbytesDiskSpilled=0 THEN 0 ",
    "      WHEN MbytesDiskSpilled<=100 THEN 1 ",
    "      WHEN MbytesDiskSpilled<=500 THEN 2 ",
    "      WHEN MbytesDiskSpilled<=1000 THEN 3 ",
    "      WHEN MbytesDiskSpilled<=10000 THEN 4 ",
    "      ELSE 5 ",
    "    END AS bucket_order ",
    f"  FROM {TABLE} ",
    "  WHERE 1=1 ",
    FILTER,
    ") t ",
    "GROUP BY spill_bucket ORDER BY bucket_order ",
])

ds("ds_sku", "Jobs by SKU", [
    "SELECT COALESCE(SKU,'Unknown') AS sku, ",
    "       COUNT(*) AS job_count ",
    f"FROM {TABLE} ",
    "WHERE 1=1 ",
    FILTER,
    "GROUP BY 1 ORDER BY job_count DESC LIMIT 20 ",
])

ds("ds_top_revenue", "Top 15 costly jobs", [
    "SELECT jobId AS job_id, MAX(customer_name) AS customer_name, ",
    "       SUM(revenue) AS revenue, ",
    "       SUM(wallclocktimeinseconds) AS runtime_sec, ",
    "       SUM(wallclocktimeinseconds)/60.0 AS runtime_min, ",
    "       MAX(status) AS status, ",
    "       MAX(clusterAvailability) AS cluster_availability, ",
    "       MAX(SKU) AS sku ",
    f"FROM {TABLE} ",
    "WHERE revenue IS NOT NULL ",
    FILTER,
    "GROUP BY jobId ",
    "ORDER BY revenue DESC LIMIT 15 ",
])

ds("ds_top_runtime", "Top 15 long-running jobs", [
    "SELECT jobId AS job_id, MAX(customer_name) AS customer_name, ",
    "       SUM(wallclocktimeinseconds) AS runtime_sec, ",
    "       SUM(wallclocktimeinseconds)/60.0 AS runtime_min, ",
    "       SUM(revenue) AS revenue, ",
    "       MAX(status) AS status, ",
    "       MAX(status_group) AS status_group, ",
    "       MAX(SKU) AS sku, ",
    "       MAX(clusterAvailability) AS cluster_availability ",
    f"FROM {TABLE} ",
    "WHERE wallclocktimeinseconds IS NOT NULL ",
    FILTER,
    "GROUP BY jobId ",
    "ORDER BY runtime_sec DESC LIMIT 15 ",
])

ds("ds_scatter", "Runtime vs revenue", [
    "SELECT jobId AS job_id, ",
    "       wallclocktimeinseconds AS runtime_sec, ",
    "       revenue, SKU AS sku, status_group ",
    f"FROM {TABLE} ",
    "WHERE wallclocktimeinseconds IS NOT NULL AND revenue IS NOT NULL ",
    FILTER,
    "ORDER BY RANDOM() LIMIT 5000 ",
])

ds("ds_failure_matrix", "Failure rate by cluster x Spark", [
    "SELECT COALESCE(clusterAvailability,'Unknown') AS cluster_availability, ",
    "       COALESCE(sparkVersion,'Unknown') AS spark_version, ",
    "       COUNT(*) AS total_jobs, ",
    "       SUM(CASE WHEN status_group='failure' THEN 1 ELSE 0 END) AS failed_jobs, ",
    "       ROUND(100.0*SUM(CASE WHEN status_group='failure' THEN 1 ELSE 0 END)/COUNT(*),2) AS failure_rate_pct ",
    f"FROM {TABLE} ",
    "WHERE 1=1 ",
    FILTER,
    "GROUP BY 1,2 HAVING COUNT(*)>=5 ",
    "ORDER BY failure_rate_pct DESC LIMIT 50 ",
])

ds("ds_high_spill_long", "High-spill & long-running", [
    "WITH scoped AS ( ",
    f"  SELECT * FROM {TABLE} ",
    "  WHERE 1=1 ",
    FILTER,
    "), thr AS ( ",
    "  SELECT approx_percentile(MbytesDiskSpilled,0.90) AS spill_thr, ",
    "         approx_percentile(wallclocktimeinseconds,0.90) AS rt_thr ",
    "  FROM scoped ",
    ") ",
    "SELECT s.jobId AS job_id, s.customer_name, ",
    "       s.MbytesDiskSpilled AS spill_mb, ",
    "       s.wallclocktimeinseconds AS runtime_sec, ",
    "       s.wallclocktimeinseconds/60.0 AS runtime_min, ",
    "       s.revenue, s.status, s.SKU AS sku, ",
    "       s.clusterAvailability AS cluster_availability, ",
    "       s.sparkVersion AS spark_version ",
    "FROM scoped s CROSS JOIN thr t ",
    "WHERE s.MbytesDiskSpilled>=t.spill_thr AND s.wallclocktimeinseconds>=t.rt_thr ",
    "ORDER BY s.MbytesDiskSpilled DESC, s.wallclocktimeinseconds DESC ",
    "LIMIT 100 ",
])

ds("ds_time_series", "Daily jobs by status", [
    "SELECT job_date, status_group, COUNT(*) AS job_count ",
    f"FROM {TABLE} ",
    "WHERE 1=1 ",
    FILTER,
    "GROUP BY 1,2 ORDER BY job_date ",
])

# Dedicated dataset to drive the customer filter dropdown
ds("ds_customers", "Customer list", [
    "SELECT 'ALL' AS customer_name ",
    "UNION ",
    "SELECT DISTINCT customer_name ",
    f"FROM {TABLE} ",
    "WHERE customer_name IS NOT NULL ",
])

# ---------------- WIDGETS ----------------
def counter(name, dataset, field_name, title, width=2, height=3):
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": [{"name": field_name, "expression": f"`{field_name}`"}],
                    "disaggregated": True,
                }
            }],
            "spec": {
                "version": 2,
                "widgetType": "counter",
                "encodings": {"value": {"fieldName": field_name, "displayName": title}},
                "frame": {"showTitle": True, "title": title},
            }
        }
    }

def bar(name, dataset, x_field, y_field, title, color_field=None,
        y_reversed=True, custom_x_sort=None, custom_y_sort=None,
        color_mappings=None):
    fields = [
        {"name": x_field, "expression": f"`{x_field}`"},
        {"name": y_field, "expression": f"`{y_field}`"},
    ]
    x_scale = {"type": "categorical"}
    if custom_x_sort:
        x_scale["sort"] = custom_x_sort
    elif y_reversed:
        x_scale["sort"] = {"by": "y-reversed"}
    encodings = {
        "x": {"fieldName": x_field, "scale": x_scale, "displayName": x_field},
        "y": {"fieldName": y_field, "scale": {"type": "quantitative"}, "displayName": y_field},
        "label": {"show": True},
    }
    if color_field:
        fields.append({"name": color_field, "expression": f"`{color_field}`"})
        color_scale = {"type": "categorical"}
        if color_mappings:
            color_scale["mappings"] = color_mappings
        encodings["color"] = {
            "fieldName": color_field, "scale": color_scale, "displayName": color_field
        }
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": fields,
                    "disaggregated": False,
                }
            }],
            "spec": {
                "version": 3,
                "widgetType": "bar",
                "encodings": encodings,
                "frame": {"showTitle": True, "title": title},
                "mark": {
                    "colors": ["#FFAB00","#00A972","#FF3621","#8BCAE7","#AB4057","#99DDB4"]
                }
            }
        }
    }

def line(name, dataset, x_field, y_field, color_field, title, color_mappings=None):
    color_scale = {"type": "categorical"}
    if color_mappings:
        color_scale["mappings"] = color_mappings
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": [
                        {"name": x_field, "expression": f"`{x_field}`"},
                        {"name": y_field, "expression": f"`{y_field}`"},
                        {"name": color_field, "expression": f"`{color_field}`"},
                    ],
                    "disaggregated": False,
                }
            }],
            "spec": {
                "version": 3,
                "widgetType": "line",
                "encodings": {
                    "x": {"fieldName": x_field, "scale": {"type": "temporal"}, "displayName": "Date"},
                    "y": {"fieldName": y_field, "scale": {"type": "quantitative"}, "displayName": "Jobs"},
                    "color": {"fieldName": color_field, "scale": color_scale, "displayName": "Status"},
                },
                "frame": {"showTitle": True, "title": title},
            }
        }
    }

def scatter(name, dataset, x_field, y_field, color_field, title):
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {
                    "datasetName": dataset,
                    "fields": [
                        {"name": x_field, "expression": f"`{x_field}`"},
                        {"name": y_field, "expression": f"`{y_field}`"},
                        {"name": color_field, "expression": f"`{color_field}`"},
                    ],
                    "disaggregated": True,
                }
            }],
            "spec": {
                "version": 3,
                "widgetType": "scatter",
                "encodings": {
                    "x": {"fieldName": x_field, "scale": {"type": "quantitative"}, "displayName": "Runtime (sec)"},
                    "y": {"fieldName": y_field, "scale": {"type": "quantitative"}, "displayName": "Revenue"},
                    "color": {"fieldName": color_field, "scale": {"type": "categorical"}, "displayName": "SKU"},
                },
                "frame": {"showTitle": True, "title": title},
            }
        }
    }

def table(name, dataset, columns, title):
    fields = [{"name": c[0], "expression": f"`{c[0]}`"} for c in columns]
    enc = {"columns": [{"fieldName": c[0], "displayName": c[1]} for c in columns]}
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": "main_query",
                "query": {"datasetName": dataset, "fields": fields, "disaggregated": True},
            }],
            "spec": {
                "version": 2,
                "widgetType": "table",
                "encodings": enc,
                "frame": {"showTitle": True, "title": title},
            }
        }
    }

def text(name, markdown):
    return {
        "widget": {
            "name": name,
            "multilineTextboxSpec": {"lines": [markdown]},
        }
    }

def filter_widget(name, dataset, field_name, title, wtype="filter-multi-select"):
    return {
        "widget": {
            "name": name,
            "queries": [{
                "name": f"{dataset}_{field_name}",
                "query": {
                    "datasetName": dataset,
                    "fields": [{"name": field_name, "expression": f"`{field_name}`"}],
                    "disaggregated": False,
                }
            }],
            "spec": {
                "version": 2,
                "widgetType": wtype,
                "encodings": {
                    "fields": [{
                        "fieldName": field_name,
                        "displayName": title,
                        "queryName": f"{dataset}_{field_name}",
                    }]
                },
                "frame": {"showTitle": True, "title": title},
            }
        }
    }

# Colour mapping for status_group – green/red/grey convention
STATUS_COLORS = [
    {"value": "success", "color": "#00A972"},
    {"value": "failure", "color": "#FF3621"},
    {"value": "other",   "color": "#919191"},
]

# ------------- Build page layouts -------------
layout = []

def add(w, x, y, width, height):
    w = dict(w)
    w["position"] = {"x": x, "y": y, "width": width, "height": height}
    layout.append(w)

# y=0 title  (6x1)
add(text("hdr-title", "## Zepto Workflow Jobs Insights — FY2026 (Apr 21 snapshot)"), 0, 0, 6, 1)
# y=1 subtitle
add(text("hdr-sub",
         "Source: `users.bhimashankar_gundad.vw_zepto_wf_jobs_fy2026`. "
         "Use the **Filters** page to scope by customer & date range."),
    0, 1, 6, 1)

# Row KPIs (y=2): 7 counters, 2+2+2+2+2+2+2 = 14 > 6 grid — skill guide says 6 cols.
# Use height 3 and width 2, so 3 counters per row; two rows.
# Row A (y=2): total_jobs, successful_jobs, failed_jobs
add(counter("kpi-total",      "ds_kpis", "total_jobs",          "Total job runs"),       0, 2, 2, 3)
add(counter("kpi-succ",       "ds_kpis", "successful_jobs",     "Successful"),           2, 2, 2, 3)
add(counter("kpi-fail",       "ds_kpis", "failed_jobs",         "Failed"),               4, 2, 2, 3)
# Row B (y=5): success_rate, avg_runtime, total_revenue, avg_revenue -> 4 x 1.5 ≈ use 6/4=1.5 → not allowed; 2+2+2 = 6 so put 3 tiles, then one more row.
add(counter("kpi-succrate",   "ds_kpis", "success_rate_pct",    "Success rate %"),       0, 5, 2, 3)
add(counter("kpi-avg-runtime","ds_kpis", "avg_runtime_sec",     "Avg runtime (sec)"),    2, 5, 2, 3)
add(counter("kpi-total-rev",  "ds_kpis", "total_revenue",       "Total revenue"),        4, 5, 2, 3)
# y=8: avg revenue (alone at width 2; pad with a small note)
add(counter("kpi-avg-rev",    "ds_kpis", "avg_revenue_per_job", "Avg revenue / job"),    0, 8, 2, 3)
add(text("hdr-note",
         "**Tip:** KPIs and every chart below respect the three global filters."),
    2, 8, 4, 3)

# Row 2 (y=11): cluster avail | spark version | sku  (3+3+... keep 2 side-by-side at width 3)
add(bar("bar-cluster-avail", "ds_cluster_avail", "cluster_availability", "job_count",
        "Jobs by cluster availability"), 0, 11, 3, 6)
add(bar("bar-spark-version", "ds_spark_version", "spark_version", "job_count",
        "Jobs by Spark version"), 3, 11, 3, 6)

# Row 3 (y=17): spill bucket | sku
add(bar("bar-spill-buckets", "ds_spill_buckets", "spill_bucket", "job_count",
        "Jobs by disk-spill bucket (MbytesDiskSpilled)",
        y_reversed=False,
        custom_x_sort={"by": "natural-order"}), 0, 17, 3, 6)
add(bar("bar-sku", "ds_sku", "sku", "job_count", "Jobs by SKU"), 3, 17, 3, 6)

# Row 4 (y=23): Top revenue bar | Top runtime bar
add(bar("bar-top-revenue", "ds_top_revenue", "job_id", "revenue",
        "Top 15 costly jobs by revenue"),
    0, 23, 3, 6)
add(bar("bar-top-runtime", "ds_top_runtime", "job_id", "runtime_min",
        "Top 15 long-running jobs (minutes)",
        color_field="status_group", color_mappings=STATUS_COLORS),
    3, 23, 3, 6)

# Row 5 (y=29): Top revenue table (full width)
add(table("tbl-top-revenue", "ds_top_revenue",
          [("job_id","Job ID"), ("customer_name","Customer"), ("revenue","Revenue"),
           ("runtime_min","Runtime (min)"), ("status","Status"),
           ("cluster_availability","Cluster Avail"), ("sku","SKU")],
          "Top 15 costly jobs — detail"),
    0, 29, 6, 6)

# Row 6 (y=35): scatter | failure-rate bar (color=cluster)
add(scatter("scatter-runtime-rev", "ds_scatter", "runtime_sec", "revenue", "sku",
            "Runtime vs revenue (sampled 5 000 rows)"),
    0, 35, 3, 6)
add(bar("bar-failure-matrix", "ds_failure_matrix", "spark_version", "failure_rate_pct",
        "Failure rate % by Spark version (coloured by cluster availability, >=5 runs)",
        color_field="cluster_availability"),
    3, 35, 3, 6)

# Row 7 (y=41): jobs over time (full width)
add(line("line-time-series", "ds_time_series", "job_date", "job_count", "status_group",
         "Jobs over time — daily count by status",
         color_mappings=STATUS_COLORS),
    0, 41, 6, 6)

# Row 8 (y=47): high-spill + long-running table (full width)
add(table("tbl-tuning-candidates", "ds_high_spill_long",
          [("job_id","Job ID"), ("customer_name","Customer"),
           ("spill_mb","Disk spill (MB)"), ("runtime_min","Runtime (min)"),
           ("revenue","Revenue"), ("status","Status"),
           ("cluster_availability","Cluster Avail"),
           ("spark_version","Spark Version"), ("sku","SKU")],
          "Tuning candidates — top-decile disk spill AND top-decile runtime"),
    0, 47, 6, 6)

main_page = {
    "name": "page-main",
    "displayName": "Overview",
    "pageType": "PAGE_TYPE_CANVAS",
    "layout": layout,
}

# ------------- Filter page (global filters) -------------
filter_layout = [
    {"widget": filter_widget("flt-customer", "ds_customers", "customer_name", "Customer")["widget"],
     "position": {"x": 0, "y": 0, "width": 2, "height": 2}},
    {"widget": filter_widget("flt-daterange", "ds_time_series", "job_date",
                             "Date range", wtype="filter-date-range-picker")["widget"],
     "position": {"x": 2, "y": 0, "width": 2, "height": 2}},
    {"widget": text("flt-note",
                    "### Filters\nThese apply to all datasets on the **Overview** page.  \n"
                    "*Customer*: choose **ALL** to include every customer; "
                    "*Date range*: bounded by data availability (2026-03-15 – 2026-04-19)."
                   )["widget"],
     "position": {"x": 4, "y": 0, "width": 2, "height": 2}},
]
filter_page = {
    "name": "page-filters",
    "displayName": "Filters",
    "pageType": "PAGE_TYPE_CANVAS",
    "layout": filter_layout,
}

dashboard = {
    "datasets": datasets,
    "pages": [filter_page, main_page],
    "uiSettings": {
        "theme": {"widgetHeaderAlignment": "ALIGNMENT_UNSPECIFIED"},
        "applyModeEnabled": False,
    },
}

outp = pathlib.Path("/Users/bhimashankar.gundad/Documents/Vibe_Coding/zepto_workflow_jobs_insights_dashboard.lvdash.json")
outp.write_text(json.dumps(dashboard, indent=2))
print(f"Wrote {outp}  {outp.stat().st_size} bytes")
print(f"Datasets: {len(datasets)}  widgets: {len(layout) + len(filter_layout)}")
