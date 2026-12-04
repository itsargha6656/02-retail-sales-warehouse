-- AI/BI dashboard datasets for the retail sales warehouse
-- In Databricks: Dashboards > Create dashboard > Data tab > "Create from SQL", paste one query per dataset.

-- Dataset: kpis  (counters: net revenue, orders, avg order value, late %)
SELECT
  ROUND(SUM(net_revenue), 2)                                    AS net_revenue,
  COUNT(DISTINCT order_id)                                      AS orders,
  ROUND(SUM(net_revenue) / COUNT(DISTINCT order_id), 2)         AS avg_order_value,
  ROUND(AVG(CASE WHEN is_late THEN 1.0 ELSE 0.0 END) * 100, 1)  AS late_pct
FROM workspace.retail_dw.fct_sales;

-- Dataset: monthly  (combo chart: bars = net_revenue, line = revenue_3m_avg; second chart: mom_growth_pct)
SELECT month, net_revenue, revenue_3m_avg, mom_growth_pct, yoy_growth_pct
FROM workspace.retail_dw.gold_monthly_revenue
ORDER BY month;

-- Dataset: region_segment  (stacked bar: x = region, y = net_revenue, color = market_segment)
SELECT region, market_segment, net_revenue
FROM workspace.retail_dw.gold_region_segment_revenue;

-- Dataset: shipping  (bar: x = ship_mode, y = late_pct)
SELECT ship_mode, order_lines, late_pct, avg_days_late_when_late, return_pct
FROM workspace.retail_dw.gold_shipping_performance
ORDER BY late_pct DESC;

-- Dataset: value_tiers  (bar: x = tier, y = pct_of_revenue)
SELECT tier, customers, pct_of_revenue
FROM workspace.retail_dw.gold_customer_value_tiers
ORDER BY value_quintile;

-- Dataset: top_customers  (table with a region filter)
SELECT region, rank_in_region, customer_name, market_segment, orders, net_revenue
FROM workspace.retail_dw.gold_top_customers_by_region
ORDER BY region, rank_in_region;
