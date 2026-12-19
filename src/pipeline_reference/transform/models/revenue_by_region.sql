select
    region,
    currency,
    count(*) as order_count,
    sum(amount) as revenue,
    '{{ var("publication_id") }}' as publication_id
from {{ ref('orders_enriched') }}
group by region, currency
