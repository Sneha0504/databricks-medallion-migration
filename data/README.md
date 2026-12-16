# Data

This project uses the **Brazilian E-Commerce Public Dataset by Olist**, from
Kaggle:

https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce

License: non-commercial use only (as stated on the Kaggle dataset page). The
data is used here for a portfolio / learning project, not commercially.

## Not committed

The raw CSVs are large (the full set is a few hundred MB) and are freely
re-downloadable, so they are **not** committed to the repo (see `.gitignore`).
Download them from the Kaggle link above and place all 9 files in
`data/raw/`.

## Expected files (9 CSVs in data/raw/)

- olist_orders_dataset.csv
- olist_order_items_dataset.csv
- olist_order_payments_dataset.csv
- olist_order_reviews_dataset.csv
- olist_customers_dataset.csv
- olist_sellers_dataset.csv
- olist_products_dataset.csv
- olist_geolocation_dataset.csv
- product_category_name_translation.csv

See `docs/data_profile.md` for the real row counts and columns.
