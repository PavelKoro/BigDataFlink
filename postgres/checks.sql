SET search_path TO petshop_star;

SELECT 'f_sale' AS table_name, COUNT(*) AS rows FROM f_sale
UNION ALL SELECT 'd_customer', COUNT(*) FROM d_customer
UNION ALL SELECT 'd_seller',   COUNT(*) FROM d_seller
UNION ALL SELECT 'd_store',    COUNT(*) FROM d_store
UNION ALL SELECT 'd_supplier', COUNT(*) FROM d_supplier
UNION ALL SELECT 'd_product',  COUNT(*) FROM d_product
UNION ALL SELECT 'd_calendar', COUNT(*) FROM d_calendar
ORDER BY 1;

SELECT
    COUNT(*) FILTER (WHERE c.customer_key IS NULL) AS no_customer,
    COUNT(*) FILTER (WHERE s.seller_key   IS NULL) AS no_seller,
    COUNT(*) FILTER (WHERE p.product_key  IS NULL) AS no_product,
    COUNT(*) FILTER (WHERE st.store_key   IS NULL) AS no_store,
    COUNT(*) FILTER (WHERE su.supplier_key IS NULL) AS no_supplier,
    COUNT(*) FILTER (WHERE d.date_key     IS NULL) AS no_date
FROM f_sale f
LEFT JOIN d_customer c  ON c.customer_key  = f.customer_key
LEFT JOIN d_seller   s  ON s.seller_key    = f.seller_key
LEFT JOIN d_product  p  ON p.product_key   = f.product_key
LEFT JOIN d_store    st ON st.store_key    = f.store_key
LEFT JOIN d_supplier su ON su.supplier_key = f.supplier_key
LEFT JOIN d_calendar d  ON d.date_key      = f.date_key;

SELECT 'customer email' AS what, email AS value, COUNT(*) FROM d_customer GROUP BY email HAVING COUNT(*) > 1
UNION ALL SELECT 'seller email',   email, COUNT(*) FROM d_seller   GROUP BY email HAVING COUNT(*) > 1
UNION ALL SELECT 'store email',    email, COUNT(*) FROM d_store    GROUP BY email HAVING COUNT(*) > 1
UNION ALL SELECT 'supplier email', email, COUNT(*) FROM d_supplier GROUP BY email HAVING COUNT(*) > 1
UNION ALL SELECT 'date', full_date::text, COUNT(*) FROM d_calendar GROUP BY full_date HAVING COUNT(*) > 1;

SELECT
    (SELECT COUNT(*) FROM f_sale WHERE date_key IS NULL)        AS sale_without_date,
    (SELECT COUNT(*) FROM d_product WHERE release_date IS NULL) AS no_release_date,
    (SELECT COUNT(*) FROM d_product WHERE expiry_date IS NULL)  AS no_expiry_date;

SELECT p.category, COUNT(*) AS sales, SUM(f.total_price) AS revenue
FROM f_sale f JOIN d_product p ON p.product_key = f.product_key
GROUP BY p.category
ORDER BY revenue DESC;

SELECT COUNT(*) AS sales, SUM(quantity) AS units, SUM(total_price) AS revenue FROM f_sale;

SELECT d.cal_month, d.month_name, COUNT(*) AS sales, SUM(f.total_price) AS revenue,
       ROUND(AVG(f.total_price), 2) AS avg_check
FROM f_sale f JOIN d_calendar d ON d.date_key = f.date_key
WHERE d.cal_year = 2021
GROUP BY d.cal_month, d.month_name
ORDER BY d.cal_month;

SELECT c.country, COUNT(*) AS sales, SUM(f.total_price) AS revenue
FROM f_sale f JOIN d_customer c ON c.customer_key = f.customer_key
GROUP BY c.country
ORDER BY revenue DESC
LIMIT 5;
